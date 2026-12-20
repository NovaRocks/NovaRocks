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

//! Fixed executors for original RPC getter and raw-source disposal jobs.
//! Their namespace and R bound come from the same Root's admitted reply index.
//! Queue drain is physical; only the original source role proves disposition.

use super::{
    control_request::ControlRequestReady,
    establish_ingress::{EstablishDisposalJob, EstablishIngressJob},
    host_executor::{
        HostExecutorHandle, HostExecutorLimits, HostExecutorPair, HostPairShutdownError,
        HostSubmitError,
    },
    preparation::{HostFairnessGroup, QueuedPreparation},
    process_control::rejected_ingress::RejectedIngressJob,
};
use novarocks_control_runtime_core::identity::{ScopeId, WorkId};
use std::num::NonZeroUsize;

enum Queued {
    Getter(EstablishIngressJob),
    Comparison(super::establish_route::EstablishComparisonJob),
    Disposal(EstablishDisposalJob),
    ReplyNotification(super::request_endpoint::RequestNotificationJob),
    RequestObservation(super::request_observation::RequestObservationJob),
    RejectedIngress(RejectedIngressJob),
}
impl QueuedPreparation for Queued {
    fn queue_key(&self) -> (ScopeId, WorkId) {
        match self {
            Self::Getter(job) => job.queue_key(),
            Self::Comparison(job) => job.queue_key(),
            Self::Disposal(job) => job.queue_key(),
            Self::ReplyNotification(job) => job.queue_key(),
            Self::RequestObservation(job) => job.queue_key(),
            Self::RejectedIngress(job) => job.queue_key(),
        }
    }
    fn fairness_group(&self, scope: ScopeId) -> HostFairnessGroup {
        match self {
            Self::Getter(job) => job.fairness_group(scope),
            Self::Comparison(job) => job.fairness_group(scope),
            Self::Disposal(job) => job.fairness_group(scope),
            Self::RejectedIngress(job) => job.fairness_group(scope),
            Self::ReplyNotification(_) | Self::RequestObservation(_) => {
                HostFairnessGroup::Scope(scope)
            }
        }
    }
}
fn run(original: Queued) {
    match original {
        Queued::Getter(job) => job.run(),
        Queued::Comparison(job) => job.run(),
        Queued::ReplyNotification(job) => job.run(),
        Queued::RequestObservation(job) => job.run(),
        Queued::RejectedIngress(job) => job.run(),
        Queued::Disposal(job) => {
            // A false result leaves the original Source role Unresolved and
            // marks its original R. Root's ready consumer reports that fault;
            // returning here signs only the physical executor body return.
            let _source_exited = job.run();
        }
    }
}
#[derive(Debug)]
pub(crate) enum EstablishExecutorStartError {
    AlreadyStarted,
    Spawn(std::io::Error),
}
impl std::fmt::Display for EstablishExecutorStartError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::AlreadyStarted => f.write_str("Establish executors already started"),
            Self::Spawn(error) => write!(f, "Establish executor worker spawn failed: {error}"),
        }
    }
}
impl std::error::Error for EstablishExecutorStartError {}
#[must_use = "Partial startup retains the actual physical queues and workers"]
pub(crate) struct EstablishExecutorStartRefusal {
    pub error: EstablishExecutorStartError,
    pub owner: Option<Box<EstablishExecutors>>,
}
impl std::fmt::Debug for EstablishExecutorStartRefusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EstablishExecutorStartRefusal")
            .field("error", &self.error)
            .field("retains_owner", &self.owner.is_some())
            .finish()
    }
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum EstablishSubmitError {
    WrongOwner,
    Host(HostSubmitError),
}

#[must_use = "Drain original source producers before closing these physical pools"]
pub(crate) struct EstablishExecutors {
    ready: ControlRequestReady,
    pools: HostExecutorPair<Queued>,
}
impl EstablishExecutors {
    pub(super) fn start(
        ready: ControlRequestReady,
        getter_workers: NonZeroUsize,
        cleanup_workers: NonZeroUsize,
    ) -> Result<Self, EstablishExecutorStartRefusal> {
        let getters = HostExecutorLimits::for_workers(getter_workers);
        let cleanup = HostExecutorLimits::for_workers(cleanup_workers);
        match HostExecutorPair::start_with_waker(
            getters,
            cleanup,
            run,
            ready.source_capacity_waker(),
        ) {
            Ok(pools) => Ok(Self { ready, pools }),
            Err((error, pools)) => Err(EstablishExecutorStartRefusal {
                error: EstablishExecutorStartError::Spawn(error),
                owner: Some(Box::new(Self { ready, pools })),
            }),
        }
    }
    pub(crate) fn handles(&self) -> Option<EstablishExecutorHandles> {
        let (getters, cleanup) = self.pools.handles()?;
        Some(EstablishExecutorHandles {
            ready: self.ready.clone(),
            getters,
            cleanup,
            control: None,
        })
    }
    pub(crate) fn shutdown(self) -> Result<(), (HostPairShutdownError, Self)> {
        let Self { ready, pools } = self;
        pools
            .shutdown()
            .map_err(|(error, pools)| (error, Self { ready, pools }))
    }
}
#[derive(Clone)]
pub(crate) struct EstablishExecutorHandles {
    ready: ControlRequestReady,
    getters: HostExecutorHandle<Queued>,
    cleanup: HostExecutorHandle<Queued>,
    control: Option<super::node_execution_executors::NodeExecutionExecutorHandles>,
}
impl EstablishExecutorHandles {
    pub(super) fn bind_control(
        &mut self,
        control: super::node_execution_executors::NodeExecutionExecutorHandles,
    ) {
        self.ready.bind_control_capacity(control.capacity_signal());
        self.control = Some(control);
    }
    pub(super) fn readers_open(&self) -> bool {
        self.getters.accepting()
    }
    pub(super) fn cleanup_open(&self) -> bool {
        self.cleanup.accepting()
    }
    pub(super) fn belongs_to(&self, ready: &ControlRequestReady) -> bool {
        self.ready.same_owner(ready)
    }
    pub(crate) fn try_submit_getter(
        &self,
        original: EstablishIngressJob,
    ) -> Result<(), (EstablishSubmitError, EstablishIngressJob)> {
        if !original.belongs_to(&self.ready) {
            return Err((EstablishSubmitError::WrongOwner, original));
        }
        self.getters
            .try_submit(Queued::Getter(original))
            .map_err(|(error, original)| {
                let Queued::Getter(original) = original else {
                    unreachable!("getter submission preserves its variant")
                };
                (EstablishSubmitError::Host(error), original)
            })
    }
    pub(crate) fn try_submit_comparison(
        &self,
        original: super::establish_route::EstablishComparisonJob,
    ) -> Result<
        (),
        (
            EstablishSubmitError,
            super::establish_route::EstablishComparisonJob,
        ),
    > {
        if !original.belongs_to(&self.ready) {
            return Err((EstablishSubmitError::WrongOwner, original));
        }
        // The getter has already returned before this same R can ask for a
        // comparison. At most one of them occupies this original queue place.
        self.getters
            .try_submit(Queued::Comparison(original))
            .map_err(|(error, original)| {
                let Queued::Comparison(original) = original else {
                    unreachable!("same original comparison")
                };
                (EstablishSubmitError::Host(error), original)
            })
    }
    pub(crate) fn try_submit_notification(
        &self,
        abort: bool,
        original: super::request_endpoint::RequestNotificationJob,
    ) -> Result<
        (),
        (
            EstablishSubmitError,
            super::request_endpoint::RequestNotificationJob,
        ),
    > {
        if !original.belongs_to(&self.ready) {
            return Err((EstablishSubmitError::WrongOwner, original));
        }
        // A Root Abort must reach its suspended caller even while the
        // ordinary cleanup pool is occupied with rich input destruction.
        if abort {
            use super::node_execution_host::task_io::TaskIoHostJob;
            let Some(control) = &self.control else {
                return Err((EstablishSubmitError::WrongOwner, original));
            };
            let group = HostFairnessGroup::Scope(original.queue_key().0);
            return control
                .try_submit_task_control(TaskIoHostJob::ReplyNotification(original), group)
                .map_err(|(error, job)| {
                    let TaskIoHostJob::ReplyNotification(job) = job else {
                        unreachable!("same Abort job")
                    };
                    (EstablishSubmitError::Host(error), job)
                });
        }
        self.cleanup
            .try_submit(Queued::ReplyNotification(original))
            .map_err(|(error, original)| {
                let Queued::ReplyNotification(original) = original else {
                    unreachable!("same original reply notification");
                };
                (EstablishSubmitError::Host(error), original)
            })
    }
    pub(crate) fn try_submit_observation(
        &self,
        abort: bool,
        original: super::request_observation::RequestObservationJob,
    ) -> Result<
        (),
        (
            EstablishSubmitError,
            super::request_observation::RequestObservationJob,
        ),
    > {
        if !original.belongs_to(&self.ready) {
            return Err((EstablishSubmitError::WrongOwner, original));
        }
        // A Root Abort must reach its suspended caller even while the
        // ordinary cleanup pool is occupied with rich input destruction.
        if abort {
            use super::node_execution_host::task_io::TaskIoHostJob;
            let Some(control) = &self.control else {
                return Err((EstablishSubmitError::WrongOwner, original));
            };
            let group = HostFairnessGroup::Scope(original.queue_key().0);
            return control
                .try_submit_task_control(TaskIoHostJob::RequestObservation(original), group)
                .map_err(|(error, job)| {
                    let TaskIoHostJob::RequestObservation(job) = job else {
                        unreachable!("same Abort job")
                    };
                    (EstablishSubmitError::Host(error), job)
                });
        }
        self.cleanup
            .try_submit(Queued::RequestObservation(original))
            .map_err(|(error, original)| {
                let Queued::RequestObservation(original) = original else {
                    unreachable!("same original protocol observation");
                };
                (EstablishSubmitError::Host(error), original)
            })
    }
    pub(crate) fn try_submit_rejected_ingress(
        &self,
        original: RejectedIngressJob,
    ) -> Result<(), (EstablishSubmitError, RejectedIngressJob)> {
        if !original.belongs_to(&self.ready) {
            return Err((EstablishSubmitError::WrongOwner, original));
        }
        self.cleanup
            .try_submit(Queued::RejectedIngress(original))
            .map_err(|(error, original)| {
                let Queued::RejectedIngress(original) = original else {
                    unreachable!("same original rejected ingress disposal");
                };
                (EstablishSubmitError::Host(error), original)
            })
    }
    pub(crate) fn try_submit_disposal(
        &self,
        original: EstablishDisposalJob,
    ) -> Result<(), (EstablishSubmitError, EstablishDisposalJob)> {
        if !original.belongs_to(&self.ready) {
            return Err((EstablishSubmitError::WrongOwner, original));
        }
        self.cleanup
            .try_submit(Queued::Disposal(original))
            .map_err(|(error, original)| {
                let Queued::Disposal(original) = original else {
                    unreachable!("disposal submission preserves its variant")
                };
                (EstablishSubmitError::Host(error), original)
            })
    }
}
