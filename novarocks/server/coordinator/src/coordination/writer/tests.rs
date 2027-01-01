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

//! Controlled protocol prefixes and real jobs exercise the writer's decision boundaries.

use super::split_turn;
use crate::coordination::{
    Coordinator,
    message::{Inbox, Message},
};
use novarocks_attempt::{
    AttemptCore,
    failure::HostFailureRef,
    input::{AttemptInput, ExecutorFact},
};
use novarocks_coordination::runtime::testing::{
    self, Failures, JobKey, Jobs, Running, StatementJob, job_failure, missing, notify_ready,
};
use novarocks_coordination::send::report::SendFailures;
use novarocks_coordination::subscription::read_record::Reception;
use novarocks_coordination_types::{
    AttemptActionId, ExecutionFailureInput, MonotonicClock, MonotonicInstant,
};
use novarocks_logical_execution::input::LogicalInput;
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    sync::Arc,
};

type Request = testing::Request<Coordinator>;
type Work = testing::Work<Coordinator>;
mod activation;
#[path = "../../fixtures/attempt.rs"]
mod attempt;
mod closure_cutoff;
mod end_delivery;
#[path = "../../fixtures/scripts.rs"]
mod scripts;
mod fixtures {
    pub(super) use super::{attempt::*, scripts::*};
}
mod exchange_demand;
mod job_exit;
mod large_frames;
mod normal_exit;
mod ready;
mod receive_order;
mod same_batch_priority;
mod seal;
mod send_settlement;
mod silence;
pub(crate) mod split_bench;
mod split_close;
mod split_interrupt;
mod split_order;
mod split_sources;
mod split_supply;
mod split_targets;
mod stop_and_withdraw;
mod stream_independence;
mod strict_tail;
mod subscription_recovery;
mod turn_order;
