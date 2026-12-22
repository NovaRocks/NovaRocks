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

//! Split supply and acknowledgement of task updates.

#![cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "Split supply is exercised directly until the writer takes over."
    )
)]

mod desk;
pub(crate) mod pump;

use crate::task_execution::{error::TaskExecutionError, pump_health::PumpCloseUnresolved};
use novarocks_attempt::{failure::HostFailureRef, input::ExecutorFact, start::PayloadRef};
use std::sync::Arc;

use desk::SplitUpdate;

/// Events from the data runtime in production order. Only PumpFinished is a
/// final protocol result. Physical exit still requires the runner's join.
pub(crate) enum SplitEvent {
    Update(SplitUpdate),
    Retire(PayloadRef),
    Fact(Box<SplitFact>),
    Unresolved(PumpCloseUnresolved),
}

pub(crate) struct SplitFact {
    pub(crate) fact: ExecutorFact,
    pub(crate) cause: Option<(HostFailureRef, TaskExecutionError)>,
}

type Emit = Arc<dyn Fn(SplitEvent) + Send + Sync>;

#[cfg(test)]
mod tests;
