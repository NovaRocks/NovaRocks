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

use super::data_runtime::CoordinatorDataRuntime;
use crate::rpc::task_transport::tests::Loopback;
use novarocks_cluster_types::testkit::worker_process_id;
use novarocks_coordinator_rpc::transport::{Client, MemoryInfoError, get_memory_info};
use novarocks_rpc_codec::rpc::RpcEndpointDomain;
use std::time::{Duration, Instant};
#[tokio::test]
async fn a_completed_capacity_refusal_keeps_the_control_connection() {
    let runtime = CoordinatorDataRuntime::new(tokio::runtime::Handle::current());
    let mut peer = Loopback::start().await;
    let process = worker_process_id();
    let endpoint = &peer.control_endpoint;

    let client = Client::endpoint_for_test(
        endpoint.rpc_endpoint().clone(),
        RpcEndpointDomain::WorkerControl,
        process,
        runtime.calls.clone(),
    );
    let read = || {
        get_memory_info(
            &runtime,
            endpoint,
            process,
            Instant::now() + Duration::from_secs(10),
        )
    };
    let first = read().await;
    let cached = client.cached_control_for_test();
    let second = read().await;
    let reused = cached
        .as_ref()
        .zip(client.cached_control_for_test())
        .is_some_and(|(a, b)| a.same_generation_for_test(&b));
    drop(cached);
    let drained = runtime
        .drain_rpc_outgoing_until(Instant::now() + Duration::from_secs(5))
        .await;
    let settled = peer.settle().await;
    for result in [first, second] {
        assert!(
            matches!(result, Err(MemoryInfoError::Rejected(ref why)) if why.contains("complete memory report too large")),
            "{result:?}"
        );
    }
    assert!(reused);
    drained.unwrap();
    assert!(settled);
}
