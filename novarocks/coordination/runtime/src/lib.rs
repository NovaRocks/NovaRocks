// SPDX-License-Identifier: Apache-2.0

//! Role-local coordination and the exclusive owner of independently running jobs.
//! Roles retain authority over admission, failure policy and shutdown deadlines.

mod runtime;
mod scope;

pub use runtime::{
    ControlTransportExecutor, CoordinationExecutor, CoordinationRuntime, JobExecutor,
};
pub use scope::{JobExit, JobScope, OutstandingJobs, ReadAbort, WaitStatus};
