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

mod feedback;

mod placement_dispatch;
mod streamed_cut;
mod supervisor;

pub use novarocks_coordination::execution::runtime_registry::*;
pub use novarocks_coordination::execution::{
    LocalExecutionDisposition, LogicalActorExitPhase, LogicalExecutionExitView,
    LogicalOwnerFailureObservation, ProcessMonotonicClock, RemoteExecutionDisposition, executor,
};
pub use novarocks_coordination::execution::{
    LogicalExecutionExitObserver, LogicalExecutionExitReceipt,
};
pub(crate) use streamed_cut::StatementProducerCut;
pub use supervisor::*;

use novarocks_coordination::execution::assert_shutdown_complete;

#[cfg(test)]
mod client_failure_tests;
#[cfg(test)]
mod memory_tests;

pub mod binding;
pub mod publish;

pub mod activation;
pub mod projection;
pub mod release;
pub mod split_supply;
