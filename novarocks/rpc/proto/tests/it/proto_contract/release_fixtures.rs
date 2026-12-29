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

use prost::Message;

use novarocks_proto::{common, novarocks};

fn id(hi: i64, lo: i64) -> common::UniqueId {
    common::UniqueId { hi, lo }
}

fn release_query_options() -> novarocks::QueryOptions {
    novarocks::QueryOptions {
        query_max_run_time_ms: Some(300_000),
        enable_profile: true,
        task_concurrency: Some(8),
        max_drivers_per_task: Some(3),
        query_memory_limit_per_node_bytes: Some(512 << 20),
        runtime_filter_scan_wait_time_ms: Some(1500),
        runtime_filter_wait_timeout_ms: Some(3000),

        enable_scan_datacache: true,
        enable_populate_datacache: true,
        enable_datacache_async_populate_mode: true,
        enable_datacache_io_adaptor: true,
        enable_cache_select: true,
        datacache_evict_probability: Some(75),
        datacache_priority: 2,
        datacache_ttl_seconds: 3600,
        datacache_sharing_work_period: 10,
        runtime_profile_report_interval: 7,
        enable_join_runtime_bitset_filter: Some(true),
        global_runtime_filter_build_max_size: 1 << 20,
        orc_use_column_names: false,
        enable_file_metacache: false,
        enable_file_pagecache: false,
    }
}

fn release_destination() -> novarocks::TaskExchangeDestination {
    novarocks::TaskExchangeDestination {
        task: Some(novarocks::TaskIdentity {
            query_execution_id: Some(release_query_execution_id()),
            stage_id: 2,
            task_id: 1,
            worker_process_id: Some(release_worker_process_id()),
        }),
        endpoint: Some(novarocks::QueryControlEndpoint {
            host: "10.0.0.8".to_string(),
            port: 8060,
        }),
        destination_node_id: 20,
    }
}

fn release_query_execution_id() -> novarocks::QueryExecutionId {
    novarocks::QueryExecutionId {
        query_id: Some(id(1, 2)),
        attempt_id: 1,
    }
}

fn release_worker_process_id() -> novarocks::WorkerProcessId {
    novarocks::WorkerProcessId {
        value: vec![1, 0, 0, 0, 0, 0, 0x70, 0, 0x80, 0, 0, 0, 0, 0, 0, 1],
    }
}

fn release_deployment() -> novarocks::TaskDescriptor {
    novarocks::TaskDescriptor {
        coordinator_process_id: Some(novarocks::CoordinatorProcessId {
            value: vec![1, 0, 0, 0, 0, 0, 0x70, 0, 0x80, 0, 0, 0, 0, 0, 0, 2],
        }),
        identity: Some(novarocks::TaskIdentity {
            query_execution_id: Some(release_query_execution_id()),
            stage_id: 1,
            task_id: 1,
            worker_process_id: Some(release_worker_process_id()),
        }),
        width: Some(novarocks::task_descriptor::Width::Bound(8)),
        topology: Some(novarocks::TaskExchangeTopology {
            outbound: vec![novarocks::TaskExchangeEdge {
                edge_id: 1,
                destination_node_id: 20,
                partitioning: novarocks::ExchangePartitioning::Hash as i32,
                destinations: vec![release_destination()],
                sender_ordinal: 0,
                sender_count: 1,
            }],
            inbound: vec![],
        }),
    }
}

fn release_create_task_request() -> novarocks::CreateTaskRequest {
    novarocks::CreateTaskRequest {
        fragment_package: bytes::Bytes::from_static(b"compiled package"),
        deployment: release_deployment().encode_to_vec().into(),
    }
}

#[test]
fn release_create_task_carrier_fixtures_decode() {
    let request = release_create_task_request();
    let request = novarocks::CreateTaskRequest::decode(request.encode_to_vec().as_slice())
        .expect("CreateTaskRequest fixture decodes");
    assert_eq!(request.fragment_package.as_ref(), b"compiled package");
    let deployment = novarocks::TaskDescriptor::decode(request.deployment).unwrap();
    assert_eq!(deployment, release_deployment());
    let destination = deployment
        .topology
        .unwrap()
        .outbound
        .remove(0)
        .destinations
        .remove(0);
    assert_eq!(destination, release_destination());
}

/// Query-wide options travel only in the header that creates a context: a
/// create carries a task's parallelism in its descriptor and nothing else of
/// them. The release options corpus therefore round-trips through its one
/// remaining carrier.
#[test]
fn release_query_options_fixture_round_trips_through_creation_header() {
    let establish = novarocks::NodeExecutionCreationHeader {
        catalog_assignment: None,
        query_options: Some(release_query_options()),
        ..Default::default()
    };
    let decoded =
        novarocks::NodeExecutionCreationHeader::decode(establish.encode_to_vec().as_slice())
            .expect("NodeExecutionCreationHeader fixture decodes");
    assert_eq!(decoded.query_options, Some(release_query_options()));
}
