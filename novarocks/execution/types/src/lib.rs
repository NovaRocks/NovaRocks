// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

//! Stable, transport-neutral contracts shared by query coordination and workers.
//!
//! This crate owns exact execution identities, immutable task descriptions,
//! closed operations, receipts, lifecycle observations, and pure transition
//! classifiers. It contains no generated transport model, I/O, compiler,
//! scheduler, or execution-kernel implementation.

pub mod conclusion;
pub mod creation;
pub mod descriptor;
pub mod domain;
pub mod exchange_flow;
mod exchange_input_order;
pub mod finisher;
pub mod identity;
pub mod lease;
pub mod local_memory;
pub mod membership;
pub mod operation;
pub mod ordered_retained_stream;
pub mod participation_convergence;
pub mod result_support;
pub mod root_lifetime;
pub mod status;
pub mod task_convergence;
pub mod transition;

/// Trino's default local wait after a stop or failure, shared by both roles.
pub const DEFAULT_TASK_TERMINATION_TIMEOUT: std::time::Duration =
    std::time::Duration::from_secs(60);

/// Stable namespace used by protocol codecs and role applications.
pub mod task_execution {
    pub mod participation_convergence {
        pub use crate::participation_convergence::*;
    }
    pub mod creation {
        pub use crate::creation::*;
    }
    pub mod descriptor {
        pub use crate::descriptor::*;
    }
    pub mod domain {
        pub use crate::domain::*;
    }
    pub mod identity {
        pub use crate::identity::*;
    }
    pub mod lease {
        pub use crate::lease::*;
    }
    pub mod membership {
        pub use crate::membership::*;
    }
    pub mod operation {
        pub use crate::operation::*;
    }
    pub mod status {
        pub use crate::status::*;
    }
    pub mod task_convergence {
        pub use crate::task_convergence::*;
    }
    pub mod transition {
        pub use crate::transition::*;
    }
}

pub use conclusion::*;
pub use creation::*;
pub use descriptor::*;
pub use domain::*;
pub use exchange_flow::*;
pub use exchange_input_order::ExchangeInputOrder;
pub use finisher::*;
pub use identity::*;
pub use lease::*;
pub use membership::*;
pub use novarocks_failure_types as failure;
pub use operation::*;
pub use participation_convergence::*;
pub use status::*;
pub use task_convergence::*;
pub use transition::*;

pub mod root_result;

mod query_identity;
pub use query_identity::*;

#[cfg(any(test, novarocks_dev_controls))]
pub mod testkit;
