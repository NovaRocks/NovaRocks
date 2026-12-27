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

//! Cross the role boundary with the original RPC dial and memory manager.
use super::{Manager, Metrics, Telemetry};
use crate::rpc::data_runtime::CoordinatorDataRuntime;
use novarocks_cluster_types::testkit::worker_process_id;
use novarocks_coordination::topology::CoordinatorNodeManager;
use novarocks_execution_types::RuntimeEndpoint;
use std::{
    sync::Arc,
    time::{Duration, Instant},
};
#[tokio::test]
async fn cluster_memory_stop_releases_inflight_dial_and_joins_the_original_runner() {
    use novarocks_cluster_types::{InstallationNodeId, NodeVersion};
    use novarocks_coordination::execution::LogicalExecutionRuntimeRegistry;
    use novarocks_execution_types::WorkerProcessDescriptor;
    let topology = Arc::new(CoordinatorNodeManager::new_transient_for_test(1));
    let mut registry = LogicalExecutionRuntimeRegistry::new();
    let runtime = CoordinatorDataRuntime::new(tokio::runtime::Handle::current());
    let metrics = Metrics::new(registry.handle()).unwrap();
    let telemetry = Telemetry::new(
        metrics.clone(),
        #[cfg(novarocks_dev_controls)]
        None,
    );
    let mut manager = Manager::start(
        topology.clone(),
        |job| runtime.spawn(job),
        runtime.calls.clone(),
        registry.handle(),
        Default::default(),
        Default::default(),
        telemetry,
        #[cfg(novarocks_dev_controls)]
        None,
    );
    let mut reader = manager.subscribe();
    let id = worker_process_id();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let data = RuntimeEndpoint::from_socket_addr(([127, 0, 0, 1], address.port() ^ 1).into());
    let descriptor = WorkerProcessDescriptor::try_new(
        id,
        data,
        RuntimeEndpoint::from_socket_addr(address),
        "topology-test",
        "test-build",
        NodeVersion::try_new("novarocks-00000071").unwrap(),
        Some(InstallationNodeId::try_new("worker-memory-test").unwrap()),
    )
    .unwrap();
    topology.observe_backend_for_test(&descriptor);
    let bound = Duration::from_secs(5);
    tokio::time::timeout(bound, reader.changed())
        .await
        .unwrap()
        .unwrap();
    assert!(reader.current().nodes.contains_key(&id));
    let (peer, _) = tokio::time::timeout(bound, listener.accept())
        .await
        .unwrap()
        .unwrap();
    assert!(manager.running());
    assert!(reader.current().nodes[&id].last_result.is_none());
    manager.stop();
    let deadline = Instant::now() + bound;
    manager.shutdown_until(deadline).await.unwrap();
    assert!(!manager.join_pending());
    assert!(!manager.running());
    assert_eq!(
        registry.handle().memory_failure_totals(),
        Default::default()
    );
    drop(peer);
    runtime.drain_rpc_outgoing_until(deadline).await.unwrap();
    registry.shutdown_until(deadline).await.unwrap();
}
