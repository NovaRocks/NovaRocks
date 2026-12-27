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

//! Check original timer keys and ownership, which are private to the role.

use super::*;
use crate::ManualClock;
use novarocks_execution_types::{AttemptId, QueryExecutionId, QueryId, StageId, TaskId};
use std::time::Duration;

const TIMEOUT: Duration = Duration::from_millis(20);

fn fixture() -> (
    Arc<ManualClock>,
    WorkerLocalActivity,
    NodeExecutionRef,
    TaskIdentity,
) {
    let clock = Arc::new(ManualClock::new());
    let role = WorkerLocalActivity::with_clock(
        crate::local_activity::TestTermination(TIMEOUT),
        clock.clone(),
    );
    let node_execution = NodeExecutionRef::new(
        QueryExecutionId::new(QueryId::new(551, 552), AttemptId::new(1).unwrap()).unwrap(),
        novarocks_cluster_types::testkit::coordinator_process_id(),
        novarocks_cluster_types::testkit::worker_process_id(),
    );
    let task = TaskIdentity::new(
        node_execution.query_execution_id(),
        StageId::new(1).unwrap(),
        TaskId::new(1).unwrap(),
        node_execution.worker_process_id(),
    );
    (clock, role, node_execution, task)
}

#[test]
fn only_actual_exit_cancels_the_first_deadline_and_old_notifications_cannot_reach_a_new_slot() {
    let (clock, role, _, task) = fixture();
    let old = role.task(task);
    old.begin_cleanup();
    clock.advance(TIMEOUT / 2);
    let deadline = role.advance(role.now()).unwrap();
    old.exited();
    assert!(!role.has_active_local_work());
    assert_eq!(role.waiting_deadlines(), 0);

    let work = role.task(task);
    work.begin_cleanup();
    old.unresolved();
    old.exited();
    clock.advance(TIMEOUT / 2);
    assert_eq!(role.now(), deadline);
    work.begin_cleanup();
    work.unresolved();
    assert!(role.advance(role.now()).is_some());
    assert!(role.has_active_local_work());
    clock.advance(TIMEOUT / 2);
    role.observe_deadline();
    assert_eq!(role.detached_count(WorkKind::Task), 1);
    assert!(!role.has_active_local_work());
    work.unresolved();
    role.detach_for_shutdown();
    assert_eq!(role.waiting_deadlines(), 0);
    assert_eq!(role.detached_count(WorkKind::Task), 1);
    work.exited();
    assert_eq!(role.detached_count(WorkKind::Task), 0);
}

#[test]
fn node_execution_count_follows_start_detachment_and_exit() {
    let (clock, role, id, task) = fixture();
    let _task = role.task(task);
    assert_eq!(role.active_node_executions(), 0);
    let work = role.node_execution(id);
    assert_eq!(role.active_node_executions(), 1);
    work.begin_cleanup();
    clock.advance(TIMEOUT);
    role.observe_deadline();
    assert_eq!(role.detached_count(WorkKind::NodeExecution), 1);
    assert_eq!(role.active_node_executions(), 0);
    work.exited();

    let next = role.node_execution(id);
    assert_eq!(role.active_node_executions(), 1);
    next.exited();
    assert_eq!(role.active_node_executions(), 0);
}

#[tokio::test]
async fn a_waiter_for_local_exit_resumes_when_the_only_blocking_child_detaches() {
    let (clock, role, id, task) = fixture();
    let node_execution = role.node_execution(id);
    let child = role.task(task);
    node_execution.begin_cleanup();
    node_execution.set_own_activity(false, false);
    child.begin_cleanup();
    let drained = role.wait_for_local_work_exit();
    tokio::pin!(drained);
    assert!(futures::poll!(drained.as_mut()).is_pending());
    clock.advance(TIMEOUT);
    assert!(futures::poll!(drained.as_mut()).is_pending());

    role.observe_deadline();
    drained.await;
    assert_eq!(role.detached_count(WorkKind::Task), 1);
    assert_eq!(role.detached_count(WorkKind::NodeExecution), 0);
    child.exited();
    assert_eq!(role.detached_count(WorkKind::Task), 0);
    node_execution.set_own_activity(true, false);
    node_execution.exited();
    assert!(!role.has_active_local_work());
}

#[test]
fn only_a_new_stall_after_a_late_task_can_charge_the_node_execution() {
    for stalled in [false, true] {
        let (clock, role, id, task) = fixture();
        let node_execution = role.node_execution(id);
        let child = role.task(task);
        let first = role.now();
        node_execution.begin_cleanup();
        node_execution.set_own_activity(false, false);
        child.begin_cleanup();
        clock.advance(TIMEOUT);
        role.observe_deadline();
        assert_eq!(role.detached_count(WorkKind::Task), 1);
        assert!(!role.has_active_local_work());

        child.exited();
        node_execution.set_own_activity(true, true);
        node_execution.begin_cleanup();
        assert_eq!(
            node_execution.observation.lock().unwrap().first,
            Some(first)
        );
        assert!(
            !role.has_active_local_work(),
            "drain cannot acquire a new timeout"
        );
        role.observe_deadline();
        assert_eq!(role.detached_count(WorkKind::Task), 0);
        assert_eq!(role.detached_count(WorkKind::NodeExecution), 0);
        clock.advance(TIMEOUT / 2);
        node_execution.set_own_activity(true, true);
        node_execution.begin_cleanup();
        if stalled {
            clock.advance(TIMEOUT / 2);
            role.observe_deadline();
            assert_eq!(role.detached_count(WorkKind::NodeExecution), 1);
        }
        node_execution.exited();
        assert_eq!(role.waiting_deadlines(), 0);
        assert_eq!(role.detached_count(WorkKind::NodeExecution), 0);
    }
}

#[test]
fn a_timely_child_cannot_postpone_the_original_node_execution_deadline() {
    let (clock, role, id, _) = fixture();
    let node_execution = role.node_execution(id);
    node_execution.begin_cleanup();
    node_execution.set_own_activity(false, false);
    clock.advance(TIMEOUT / 2);
    node_execution.set_own_activity(true, true);
    assert!(role.has_active_local_work());
    clock.advance(TIMEOUT / 2);
    role.observe_deadline();
    assert_eq!(role.detached_count(WorkKind::NodeExecution), 1);
    node_execution.exited();
}

#[test]
fn a_late_task_stop_can_unblock_sealing_before_task_disposal_exits() {
    let (clock, role, id, task) = fixture();
    let node_execution = role.node_execution(id);
    let child = role.task(task);
    node_execution.begin_cleanup();
    node_execution.set_own_activity(false, false);
    child.begin_cleanup();
    clock.advance(TIMEOUT);
    role.observe_deadline();
    assert_eq!(role.detached_count(WorkKind::Task), 1);

    // The seal starts while the original Task's disposal remains charged.
    node_execution.set_own_activity(true, true);
    node_execution.set_own_activity(true, false);
    role.observe_deadline();
    assert_eq!(role.detached_count(WorkKind::NodeExecution), 0);
    assert!(!role.has_active_local_work());

    clock.advance(TIMEOUT / 2);
    child.exited();
    node_execution.set_own_activity(true, true);
    clock.advance(TIMEOUT / 2);
    role.observe_deadline();
    assert_eq!(role.detached_count(WorkKind::Task), 0);
    assert_eq!(role.detached_count(WorkKind::NodeExecution), 1);
    node_execution.exited();
}
