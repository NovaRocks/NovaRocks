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

use novarocks_cluster_types::{CoordinatorProcessId, WorkerProcessId};
use novarocks_execution_types::{
    AttemptId, NodeExecutionRef, QueryExecutionId, QueryId, StageId, TaskId, TaskIdentity,
    TaskOutputFacts, TaskState, TaskStatus, TaskStatusVersion,
};
use novarocks_worker_decisions::retention::MonotonicInstant;
use std::time::Duration;

pub(crate) fn bytes(n: u8) -> [u8; 16] {
    let mut bytes = [n; 16];
    bytes[6] = 0x70;
    bytes[8] = 0x80;
    bytes
}

pub(crate) fn at(n: u64) -> MonotonicInstant {
    MonotonicInstant::from_origin(Duration::from_secs(n))
}
pub(crate) fn node_execution() -> NodeExecutionRef {
    NodeExecutionRef::new(
        QueryExecutionId::new(QueryId::new(7101, 7102), AttemptId::new(1).unwrap()).unwrap(),
        CoordinatorProcessId::try_from_bytes(bytes(1)).unwrap(),
        WorkerProcessId::try_from_bytes(bytes(2)).unwrap(),
    )
}
pub(crate) fn task(n: u32) -> TaskIdentity {
    let c = node_execution();
    TaskIdentity::new(
        c.query_execution_id(),
        StageId::new(1).unwrap(),
        TaskId::new(n).unwrap(),
        c.worker_process_id(),
    )
}
pub(crate) fn status(version: u64) -> TaskStatus {
    TaskStatus::try_new(
        task(1),
        TaskStatusVersion::new(version).unwrap(),
        TaskState::Planned,
        None,
        TaskOutputFacts::new(false),
    )
    .unwrap()
}
