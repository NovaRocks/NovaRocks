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

//! The writer samples the registration frozen before startup, even after address reuse.

use super::{FrozenMember, Members};
use crate::{task_execution::clock::ManualClock, topology::CoordinatorNodeManager};
use novarocks_attempt::input::{ExecutorFact, MembershipObservation};
use novarocks_cluster_types::{
    InstallationNodeId, NodeVersion, WorkerProcessId,
    testkit::{coordinator_process_id, worker_process_id},
};
use novarocks_coordination_types::{AttemptRequestToken, MonotonicClock};
use novarocks_execution_types::{
    AttemptId, NodeExecutionRef, QueryExecutionId, QueryId, RuntimeEndpoint,
    WorkerProcessDescriptor,
};
use novarocks_query::api::{
    WorkerProcessObservation, WorkerProcessObservationPort, WorkerTopologyError,
};
use std::{num::NonZeroU64, sync::Arc, time::Duration};

fn descriptor(data: i32) -> WorkerProcessDescriptor {
    WorkerProcessDescriptor::try_new(
        worker_process_id(),
        RuntimeEndpoint::new("127.0.0.1", data).unwrap(),
        RuntimeEndpoint::new("127.0.0.1", 9011).unwrap(),
        "topology-test",
        "test-build",
        NodeVersion::try_new("novarocks-00000071").unwrap(),
        Some(InstallationNodeId::try_new("worker-9011").unwrap()),
    )
    .unwrap()
}

fn freeze(
    source: &dyn WorkerProcessObservationPort,
    descriptor: &WorkerProcessDescriptor,
) -> FrozenMember {
    FrozenMember {
        node_execution: NodeExecutionRef::new(
            QueryExecutionId::new(QueryId::new(7, 9), AttemptId::new(1).unwrap()).unwrap(),
            coordinator_process_id(),
            descriptor.process_id(),
        ),
        endpoint: descriptor.endpoint().clone(),
        observation: source
            .bind_process_at_endpoint(descriptor.process_id(), descriptor.endpoint()),
    }
}

#[tokio::test]
async fn replacement_remains_visible_to_the_original_binding_after_process_changes_coalesce() {
    let service = Arc::new(CoordinatorNodeManager::new_transient_for_test(2));
    let original = descriptor(9010);
    let next = descriptor(9020);
    let last = descriptor(9030);
    service.observe_backend_for_test(&original);
    let frozen = freeze(service.as_ref(), &original);
    let node = frozen.node_execution;
    let (mut members, initial) = Members::subscribe(service.clone(), Arc::from([frozen]));
    assert_eq!(
        initial.processes[&node],
        MembershipObservation::ExactOriginal
    );
    service.observe_backend_for_test(&next);
    service.observe_backend_for_test(&last);
    let current = tokio::time::timeout(Duration::from_secs(1), members.changed())
        .await
        .unwrap();
    assert!(current.revision > initial.revision);
    let expected = MembershipObservation::ExactReplacement(next.process_id());
    assert_eq!(current.processes[&node], expected);
    assert_eq!(
        service
            .observe_process_at_endpoint(original.process_id(), original.endpoint())
            .unwrap(),
        WorkerProcessObservation::Unobservable
    );
    assert!(futures::poll!(Box::pin(members.changed())).is_pending());
    let clock = ManualClock::new();
    clock.advance(Duration::from_secs(2));
    let token = AttemptRequestToken::new(NonZeroU64::MIN);
    let ExecutorFact::ProcessSnapshot {
        request,
        node_execution,
        sampled_at,
        observation,
    } = members.read(token, node, &clock)
    else {
        panic!("expected an explicit sample")
    };
    assert_eq!(request, token);
    assert_eq!(node_execution, node);
    assert_eq!(sampled_at, clock.now());
    assert_eq!(observation, expected);
}

struct Unavailable;
impl WorkerProcessObservationPort for Unavailable {
    fn observe_process_at_endpoint(
        &self,
        _: WorkerProcessId,
        _: &RuntimeEndpoint,
    ) -> Result<WorkerProcessObservation, WorkerTopologyError> {
        Err(WorkerTopologyError::RevisionExhausted)
    }
}

#[tokio::test]
async fn a_closed_source_stays_dormant_but_explicit_sampling_retains_the_original_error() {
    let frozen = freeze(&Unavailable, &descriptor(9010));
    let node = frozen.node_execution;
    let (mut members, initial) = Members::subscribe(Arc::new(Unavailable), Arc::from([frozen]));
    assert_eq!(initial.processes[&node], MembershipObservation::Unobserved);
    assert_eq!(
        members.errors,
        [(node, WorkerTopologyError::RevisionExhausted)]
    );
    for _ in 0..2 {
        assert!(futures::poll!(Box::pin(members.changed())).is_pending());
        assert!(members.changes.is_none());
    }
    let token = AttemptRequestToken::new(NonZeroU64::MIN);
    assert!(matches!(
        members.read(token, node, &ManualClock::new()),
        ExecutorFact::ProcessSnapshot {
            observation: MembershipObservation::Unobserved,
            ..
        }
    ));
    assert_eq!(
        members.sample_error,
        Some((token, node, WorkerTopologyError::RevisionExhausted))
    );
}
