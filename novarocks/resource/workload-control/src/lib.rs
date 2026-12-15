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

//! Process-local work admission, responsibility and allocation accounting.
//!
//! A scope identifies responsibility; it is neither an execution permit nor a
//! memory reservation. Product owners retain their state machines and locks.
//! Resource guarantees cover allocations represented by this authority's
//! reservations and charges, not process RSS or memory on another process.
//!
//! Production entry points must validate a scope and acquire the applicable
//! stage. A scope cannot be manufactured by callers:
//! ```compile_fail
//! use novarocks_workload_control::WorkScope;
//! let scope = WorkScope::default();
//! ```
//! ```compile_fail
//! use novarocks_workload_control::WorkScope;
//! let scope = WorkScope {};
//! ```
//!
//! Process lifecycle authority is unique, while injected handles are narrow:
//! ```compile_fail
//! use novarocks_workload_control::WorkloadControl;
//! fn process_owner() -> WorkloadControl { unimplemented!() }
//! let second_owner = process_owner().clone();
//! ```
//! ```compile_fail
//! use novarocks_workload_control::RootAdmissionHandle;
//! fn admission() -> RootAdmissionHandle { unimplemented!() }
//! admission().mark_ready();
//! ```
//! ```compile_fail
//! use novarocks_workload_control::RootAdmissionHandle;
//! fn admission() -> RootAdmissionHandle { unimplemented!() }
//! let _ = admission().next_control();
//! ```
//! ```compile_fail
//! use novarocks_workload_control::{RootAdmissionHandle, WorkloadProgressRevision};
//! fn admission() -> RootAdmissionHandle { unimplemented!() }
//! fn revision() -> WorkloadProgressRevision { unimplemented!() }
//! let _ = admission().wait_progress(revision());
//! ```
//! ```compile_fail
//! use novarocks_workload_control::{WorkClass, WorkRequest, WorkloadObservationHandle};
//! fn observation() -> WorkloadObservationHandle { unimplemented!() }
//! let _ = observation().try_begin_root(WorkRequest::new(WorkClass::Query));
//! ```
//! ```compile_fail
//! use novarocks_workload_control::LocalResourceAuthority;
//! fn resources() -> LocalResourceAuthority { unimplemented!() }
//! resources().close_admission();
//! ```

mod admission;
mod cancellation;
pub mod joint_admission;
mod observation;
mod queue;
mod resource;
mod result_window;
mod scope;

pub use admission::{
    QueryAdmission, ResourceGroup, ResultQueryAdmission, Stage, StageAdmission, StagePermit,
    StageRequest, StatementAdmission,
};
pub use cancellation::{CancellationReason, CancellationView};
pub use joint_admission::ResponsibilityConfig;
pub use observation::{
    ControlIntent, ControlIntents, ControlPermit, Obligation, ObligationEndSnapshot, ObligationKey,
    ObligationKind, ObligationSnapshot, OwnerState, RootLifecycleSnapshot, ScopeSnapshot,
    UsageObservation, WorkClassTotals, WorkloadObservationHandle, WorkloadSnapshot,
};
pub use resource::{
    AllocationCharge, LocalResourceAuthority, Reservation, ResourceClass, ResourceConfig,
    ResourceSnapshot,
};
pub use result_window::{
    ResultCapacityConfig, ResultCapacityHandle, ResultCapacitySnapshot, ResultClosingCut,
    ResultPayloadBytes, ResultReplayBudget, ResultReplayBytes, ResultWindowAlias,
    ResultWindowClass, ResultWindowGrant,
};
pub use role_poll::{PollRoleGeometry, PollRoleSourceBacking};
pub use scope::{
    BusinessPermit, CountedWorkloadControlParts, DeadlineExpiryHandle, PendingQueryRoot,
    QueryConcurrencyPermit, RootAdmissionHandle, RootWork, ServingState,
    WorkCancellationRequestOutcome, WorkCancellationRequester, WorkClass, WorkId, WorkOwner,
    WorkRequest, WorkRetirementObserver, WorkScope, WorkSuccessSealOutcome, WorkSuccessSealer,
    WorkloadConfig, WorkloadControl, WorkloadControlParts, WorkloadProgress,
    WorkloadProgressNotification, WorkloadProgressRevision, WorkloadShutdown,
    WorkloadShutdownError, WorkloadShutdownFailure,
};

mod failure_projection;

/// Admission failures never imply cancellation, physical stop, or release.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum WorkError {
    InvalidConfig(&'static str),
    Closed,
    NotReady,
    Released,
    ForeignAuthority,
    Cancelled(CancellationReason),
    Capacity(&'static str),
    QueryQueueFull(ResourceGroup),
    /// Only this capacity wait expired; the logical work remains active.
    CapacityWaitTimeout,
    AlreadyAdmitted,
    AlreadyWaitingForResource(ResourceClass),
    /// Both RPC sources are intact, but a control binding is being adjusted.
    RpcAdmissionConflict,
    Conflict,
    OwnerStillPresent,
    ArithmeticOverflow,
}

impl std::fmt::Display for WorkError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::InvalidConfig(field) => write!(f, "Invalid workload configuration: {field}"),
            Self::Closed => f.write_str("New work admission is closed"),
            Self::NotReady => f.write_str("Work admission is not ready"),
            Self::Released => f.write_str("Work responsibility is already released"),
            Self::ForeignAuthority => f.write_str("Scope belongs to a different local authority"),
            Self::Cancelled(reason) => write!(f, "Work is cancelled: {reason:?}"),
            Self::Capacity(resource) => write!(f, "Work capacity exhausted: {resource}"),
            Self::QueryQueueFull(group) => write!(
                f,
                "Too many queued queries for resource group '{}'",
                group.as_str()
            ),
            Self::CapacityWaitTimeout => f.write_str("Capacity wait deadline exceeded"),
            Self::AlreadyAdmitted => f.write_str("Work already holds or awaits this stage"),
            Self::AlreadyWaitingForResource(class) => {
                write!(f, "Work already has a {class:?} resource capacity wait")
            }
            Self::RpcAdmissionConflict => {
                f.write_str("RPC admission conflicts with a control binding adjustment")
            }
            Self::Conflict => f.write_str("Work identity has conflicting facts"),
            Self::OwnerStillPresent => f.write_str("Work still has an active owner"),
            Self::ArithmeticOverflow => f.write_str("Work accounting overflow"),
        }
    }
}

impl std::error::Error for WorkError {}

mod control_storage;
mod role_poll;

pub use control_storage::ControlStorageConfig;
pub use role_poll::ingress::{MountAttempt, RoleIngress};
pub use role_poll::{
    PollCompletion, PollFailure, PollOutput, PollTurnCompletion, RoleBackingRetirementObserver,
    RolePollBank,
};
