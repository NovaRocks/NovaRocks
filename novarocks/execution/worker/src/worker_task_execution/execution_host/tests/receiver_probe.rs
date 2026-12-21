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
use novarocks_execution::runtime::task::io::{
    ExchangeReceiverKey, ExchangeReceiverPort,
    exchange_receiver::ExecutionRuntimeExchangeReceiverPort,
};

pub(in crate::worker_task_execution) fn check_refused_binding(body: &Body, nodes: [i32; 2]) {
    let query = 91_219;
    let mut port = None;
    let fixture = OwnerFixture::with_host(query, 1, 256 * 1024 * 1024, false, None, |host| {
        let receiver = Arc::new(RetirementPort {
            inner: Arc::new(ExecutionRuntimeExchangeReceiverPort::new(
                host.execution_runtime.clone(),
            )),
            removed: AtomicUsize::new(0),
            cancelled: AtomicUsize::new(0),
            expected_schema: Mutex::new(None),
            task_scope: None,
            bind_attempts: Some(AtomicUsize::new(0)),
        });
        host.exchange_receiver_port = receiver.clone();
        port = Some(receiver);
    });
    let port = port.unwrap();
    let task = fixture.identity(1);
    let topology = ExchangeTopology::try_new(
        vec![],
        nodes
            .into_iter()
            .map(|id| {
                ExchangeInbound::try_new(
                    FragmentNodeId::new(id),
                    vec![ExchangeSource::new(
                        identity(query, id as u32, 1),
                        UniqueId::new(query, i64::from(id)),
                        0,
                    )],
                    novarocks_execution_types::ExchangeDeliveryRequirement::DemandDriven,
                )
                .unwrap()
            })
            .collect(),
    )
    .unwrap();
    let descriptor = descriptor_with(task, UniqueId::new(query, 1), 1, topology);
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
    use novarocks_execution_types::failure::FailureProjection;
    assert_eq!(
        failure.fact(),
        novarocks_functions::KernelFailure::ResourceExhausted.failure_fact()
    );
    assert_eq!(
        port.bind_attempts.as_ref().unwrap().load(Ordering::SeqCst),
        2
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
    assert_eq!(
        port.removed.load(Ordering::SeqCst) + port.cancelled.load(Ordering::SeqCst),
        2
    );
    for node_id in nodes {
        assert!(
            port.snapshot(ExchangeReceiverKey {
                task_key: descriptor.task_key(),
                node_id
            })
            .is_none()
        );
    }
}
