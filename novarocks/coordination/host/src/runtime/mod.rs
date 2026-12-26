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

//! Single-writer coordination of a logical execution.

pub mod activation;
mod handle;
pub mod install;
mod jobs;
mod message;
pub mod ports;
pub mod release;
pub mod running;
pub mod statement;
mod supervision;
mod writer;

/// Access for role-level tests that drive the original inbox and jobs.
#[cfg(feature = "test-support")]
pub mod testing {
    pub use super::{
        handle::Handle,
        jobs::{JobKey, Request, Running, SplitJob, SplitJobKind, StatementJob, Work},
        message::{Inbox, Message, Received},
        supervision::probe,
        writer::{
            Failures, Jobs, infrastructure, job_failure, missing, notify_ready, split_turn,
            splits::start_jobs,
        },
    };
}
