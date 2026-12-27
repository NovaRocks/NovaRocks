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

use super::*;
use novarocks_cluster_types::WorkerProcessId;
use novarocks_execution_types::{
    AttemptId, QueryId, StageId, TaskOutputFacts, TaskState, TaskStatusVersion,
};
use novarocks_physical_plan::PlanVersionId;
pub enum Unbound {}
impl StatementTasks for Unbound {
    type Observation = ();
    fn observation(_: TaskIdentity, _: Option<bool>, _: Option<Arc<TaskStatus>>) {
        unreachable!("no statement writer was bound")
    }
    fn observe_tasks(&self, _: Vec<()>) -> Result<(), TaskExecutionError> {
        match *self {}
    }
}
pub fn identity(task: u32) -> TaskIdentity {
    TaskIdentity::new(
        QueryExecutionId::new(QueryId::new(91, 7), AttemptId::new(1).unwrap()).unwrap(),
        StageId::new(1).unwrap(),
        TaskId::new(task).unwrap(),
        WorkerProcessId::try_from_bytes([1, 1, 1, 1, 1, 1, 0x71, 1, 0x81, 1, 1, 1, 1, 1, 1, 1])
            .unwrap(),
    )
}
pub fn plan() -> PlanSeal {
    PlanSeal::Version(PlanVersionId::try_new([2; 16]).unwrap())
}
pub fn activation(generation: u64) -> AttemptActivationIdentity {
    AttemptActivationIdentity::from_parts(71, identity(1).query_execution_id(), generation)
}
pub fn status(task: u32, version: u64) -> TaskStatus {
    TaskStatus::try_new(
        identity(task),
        TaskStatusVersion::new(version).unwrap(),
        TaskState::Finished,
        None,
        TaskOutputFacts::new(true),
    )
    .unwrap()
}
pub fn running(task: u32, version: u64) -> TaskStatus {
    TaskStatus::try_new(
        identity(task),
        TaskStatusVersion::new(version).unwrap(),
        TaskState::Running,
        None,
        TaskOutputFacts::default(),
    )
    .unwrap()
}
pub fn pair(
    writers: &[u32],
) -> (
    AttemptProtocolFactsPublisher<Unbound>,
    AttemptProtocolFactsReceiver,
) {
    pair_with_summary_sources(writers, &[])
}
pub fn pair_with_summary_sources(
    writers: &[u32],
    summary_sources: &[u32],
) -> (
    AttemptProtocolFactsPublisher<Unbound>,
    AttemptProtocolFactsReceiver,
) {
    AttemptProtocolFactsPublisher::pair(
        FrozenAttemptProtocol::from_tasks(
            plan(),
            identity(1),
            [identity(1), identity(2), identity(3)].into(),
            writers.iter().map(|task| identity(*task)).collect(),
            PerKind {
                write_counts: (!summary_sources.is_empty())
                    .then(|| summary_sources.iter().map(|task| identity(*task)).collect()),
                delete_verification: None,
            },
        )
        .unwrap(),
    )
}
pub fn update(task: u32, status: TaskStatus) -> Update {
    let status = Arc::new(status);
    Update {
        index: task as usize - 1,
        next_usage: None,
        writer_witness: status.writer().map(|_| Arc::clone(&status)),
        status: Some(status),
    }
}
pub fn take(receiver: &mut AttemptProtocolFactsReceiver) -> AcceptedAttemptProtocolChanges {
    receiver
        .take_changes(activation(1), identity(1), plan())
        .unwrap()
        .unwrap()
}
