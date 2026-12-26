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

/// The program has one receiver per node. The Task's topology names only the
/// first, so the second cannot be built after the first already was.
pub(in crate::worker_task_execution) fn check_refused_binding(body: &Body, node: i32) {
    let query = 91_219;
    let fixture = OwnerFixture::new(query);
    let task = fixture.identity(1);
    let source = ExchangeSource::new(identity(query, node as u32, 1), 0);
    let descriptor = descriptor_with(
        task,
        1,
        inbound_topology(FragmentNodeId::new(node), vec![source]),
    );
    let accepted = fixture.create(&descriptor, body);
    assert_eq!(accepted.outcome(), OperationOutcome::Accepted);
    let status =
        fixture
            .node
            .wait_status(fixture.node_execution, task, Duration::from_secs(5), |s| {
                s.is_terminal()
            });
    assert_eq!(status.state(), TaskState::Failed);
    assert!(!status.installed());
    let Some(TerminationDetail::Failed(failure)) = status.termination() else {
        panic!("input binding must remain the originating failure")
    };
    assert_eq!(
        failure.phase(),
        novarocks_execution_types::TaskFailurePhase::Preparation
    );
    let host = fixture.host.clone();
    let manager = fixture.manager.clone();
    drop(fixture);
    assert!(!host.reads.lock().unwrap().contains_key(&task));
    assert!(host.inner.task_runtime(task).is_none());
    assert_eq!(
        manager.rpc_execution_resource_snapshot().active_fragments,
        0
    );
    assert_eq!(live_endpoints(&host.inner.execution_runtime), 0);
}
