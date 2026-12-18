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

use std::sync::Arc;

use novarocks_cluster_types::RpcEndpoint;
use novarocks_rpc_codec::TransportBudget;
use novarocks_rpc_trust::{
    DeploymentId, RpcCallerSubject, RpcTransportMode, RpcTrust, ValidatedSharedSecret,
};
use novarocks_secret::SecretValue;

use super::{CoordinatorDataRuntime, RpcChannelKey, RpcChannelSlot};
use novarocks_native_adapter::CoordinatorRpcTransport;

fn slot(key: RpcChannelKey) -> RpcChannelSlot {
    RpcChannelSlot { key, index: 0 }
}

fn lane_channel(
    channel: tonic::transport::Channel,
) -> novarocks_native_adapter::rpc_lane::RpcLaneChannel {
    novarocks_native_adapter::rpc_lane::RpcLaneChannel::new(
        channel,
        novarocks_native_adapter::rpc_lane::RpcLane::Submission,
        None,
    )
}

fn data_runtime(handle: tokio::runtime::Handle) -> CoordinatorDataRuntime {
    let trust = RpcTrust::new(
        DeploymentId::parse("coordinator-test").expect("deployment"),
        ValidatedSharedSecret::new(SecretValue::new("0123456789abcdef0123456789abcdef"))
            .expect("secret"),
        RpcCallerSubject::parse("fe@127.0.0.1:19040").expect("subject"),
        RpcTransportMode::Disabled,
    );
    CoordinatorDataRuntime::new_with_rpc_trust(
        handle,
        Arc::new(trust),
        CoordinatorRpcTransport::plaintext(),
        TransportBudget::DEFAULT,
    )
    .expect("the default task transport budget is valid")
}

#[tokio::test]
async fn capacity_capture_uses_original_rpc_pools_without_legacy_transport_owners() {
    use crate::query_execution::internal_result_cpu::InternalResultCpuOwner;
    use crate::workload::CoordinatorCapacityInputs;
    use novarocks_query::cpu::CoordinatorCpuExecutorConfig;
    use novarocks_workload_control::{WorkError, WorkloadConfig, WorkloadControl};
    use std::{
        num::NonZeroUsize,
        time::{Duration, Instant},
    };
    let data_runtime = data_runtime(tokio::runtime::Handle::current());
    let workload = WorkloadConfig::default();
    let mut control = WorkloadControl::try_new_counted(workload.clone()).unwrap();
    let config = CoordinatorCpuExecutorConfig::for_workers(NonZeroUsize::new(2).unwrap());
    let mut internal = InternalResultCpuOwner::try_new(config, &mut control.owner).unwrap();
    let inputs = CoordinatorCapacityInputs::new(config)
        .with_sources(&data_runtime)
        .unwrap();
    inputs
        .capture_sources(&workload, &internal.runtime())
        .unwrap();
    let wrong_pool = CoordinatorCapacityInputs::new(CoordinatorCpuExecutorConfig::new(
        NonZeroUsize::new(1).unwrap(),
        NonZeroUsize::new(1).unwrap(),
    ));
    let pool_refused = matches!(
        wrong_pool.capture_sources(&workload, &internal.runtime()),
        Err(WorkError::InvalidConfig(
            "coordinator actual source configuration"
        ))
    );
    let deadline = Instant::now() + Duration::from_secs(5);
    internal.shutdown_until(deadline).await.unwrap();
    control.owner.close_admission();
    control.owner.shutdown().unwrap_or_else(|failure| {
        panic!(
            "empty capacity-capture workload did not close: {}",
            failure.error()
        )
    });
    assert_eq!(
        inputs.rpc.unwrap().transport,
        data_runtime.transport_budget()
    );
    assert!(pool_refused);
}

#[test]
fn block_on_runs_outside_a_tokio_context() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("build runtime");
    let data_runtime = data_runtime(runtime.handle().clone());
    assert_eq!(data_runtime.block_on(async { 7_u8 }).expect("block_on"), 7);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn block_on_runs_inside_a_tokio_context() {
    let data_runtime = data_runtime(tokio::runtime::Handle::current());
    assert_eq!(
        data_runtime.block_on(async { 11_u8 }).expect("block_on"),
        11
    );
}

#[test]
fn channel_cache_is_scoped_to_one_role_runtime_generation() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("build runtime");
    let first = data_runtime(runtime.handle().clone());
    let (channel, _updates) =
        runtime.block_on(async { tonic::transport::Channel::balance_channel::<String>(1) });
    let endpoint = RpcEndpoint::from_host_port("be.example", 19040).expect("endpoint");
    let key = slot(RpcChannelKey {
        short_read: false,
        endpoint: endpoint.clone(),
        peer: novarocks_cluster_types::testkit::worker_process_id().into(),
        lane: novarocks_rpc_codec::rpc::CoordinatorRpcLane::Submission,
    });
    first.cache_channel(key.clone(), channel);
    assert!(first.cached_channel(&key).is_some());
    first.invalidate_channel(&endpoint);
    assert!(first.cached_channel(&key).is_none());

    let next_generation = data_runtime(runtime.handle().clone());
    assert!(next_generation.cached_channel(&key).is_none());
}

#[test]
fn stale_failure_cannot_evict_reconnected_channel() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("build runtime");
    let data_runtime = data_runtime(runtime.handle().clone());
    let endpoint = RpcEndpoint::from_host_port("be.example", 19040).expect("endpoint");
    let (first_channel, _first_updates) =
        runtime.block_on(async { tonic::transport::Channel::balance_channel::<String>(1) });
    let key = slot(RpcChannelKey {
        short_read: false,
        endpoint: endpoint.clone(),
        peer: novarocks_cluster_types::testkit::worker_process_id().into(),
        lane: novarocks_rpc_codec::rpc::CoordinatorRpcLane::Submission,
    });
    let old = runtime.block_on(async { data_runtime.cache_channel(key.clone(), first_channel) });
    assert!(data_runtime.invalidate_channel_if_current(&old));

    let (second_channel, _second_updates) =
        runtime.block_on(async { tonic::transport::Channel::balance_channel::<String>(1) });
    let replacement =
        runtime.block_on(async { data_runtime.cache_channel(key.clone(), second_channel) });
    assert!(!data_runtime.invalidate_channel_if_current(&old));
    assert!(data_runtime.cached_channel(&key).is_some());
    assert!(data_runtime.invalidate_channel_if_current(&replacement));
    assert!(data_runtime.cached_channel(&key).is_none());
}
#[tokio::test]
async fn distinct_generations_keep_inflight_dials_and_hot_connections_across_320_pools() {
    let runtime = data_runtime(tokio::runtime::Handle::current());
    let mut dials = Vec::new();
    for port in 19000..19321 {
        let key = RpcChannelKey {
            short_read: false,
            endpoint: RpcEndpoint::from_host_port("be.example", port).unwrap(),
            peer: novarocks_cluster_types::testkit::worker_process_id().into(),
            lane: novarocks_rpc_codec::rpc::CoordinatorRpcLane::Submission,
        };
        let target = slot(key);
        dials.push((target.clone(), runtime.begin_dial(target).unwrap()));
    }
    let (first, dial) = dials.remove(0);
    let (channel, _updates) = tonic::transport::Channel::balance_channel::<String>(1);
    let original = dial.publish(lane_channel(channel)).unwrap();
    assert!(runtime.cached_channel(&first).is_some());
    assert_eq!(runtime.channels.lock().unwrap().pools.len(), 321);
    runtime.invalidate_channel(&first.key.endpoint);
    assert!(runtime.cached_channel(&first).is_none());
    drop(original);
    runtime.close_rpc_outgoing().unwrap();
    assert!(runtime.channels.lock().unwrap().pools.is_empty());
    assert!(dials.iter().all(|(_, dial)| dial.is_retired()));
}

#[tokio::test]
async fn outgoing_close_retires_ready_and_dialing_generations_and_refuses_late_publish() {
    let runtime = data_runtime(tokio::runtime::Handle::current());
    let key = RpcChannelKey {
        short_read: false,
        endpoint: RpcEndpoint::from_host_port("be.example", 19040).unwrap(),
        peer: novarocks_cluster_types::testkit::worker_process_id().into(),
        lane: novarocks_rpc_codec::rpc::CoordinatorRpcLane::Submission,
    };
    let ready_slot = slot(key.clone());
    let (channel, _updates) = tonic::transport::Channel::balance_channel::<String>(1);
    let escaped = runtime.cache_channel(ready_slot.clone(), channel);
    let dialing_slot = RpcChannelSlot {
        key: key.clone(),
        index: 1,
    };
    let original_dial = runtime.begin_dial(dialing_slot.clone()).unwrap();
    let follower = runtime.begin_dial(dialing_slot.clone()).unwrap();
    runtime.close_rpc_outgoing().unwrap();
    let (late, _updates) = tonic::transport::Channel::balance_channel::<String>(1);
    let rejected = original_dial.publish(lane_channel(late)).is_err();
    let retired_ready = escaped
        .generation()
        .retired
        .load(std::sync::atomic::Ordering::Acquire);
    let retired_follower = follower.is_retired() && follower.ready_channel().is_err();
    let not_cached = runtime.cached_channel(&ready_slot).is_none();
    let refused = runtime.select_slot(&key).is_err() && runtime.begin_dial(dialing_slot).is_err();
    let empty = runtime.channels.lock().unwrap().pools.is_empty();
    runtime.close_rpc_outgoing().unwrap();
    drop(follower);
    drop(escaped);
    assert!(rejected && retired_ready && retired_follower && not_cached && refused && empty);
}

#[tokio::test]
async fn retired_inflight_dial_cannot_publish_or_delete_its_replacement_generation() {
    let runtime = data_runtime(tokio::runtime::Handle::current());
    let key = slot(RpcChannelKey {
        short_read: false,
        endpoint: RpcEndpoint::from_host_port("be.example", 19040).unwrap(),
        peer: novarocks_cluster_types::testkit::worker_process_id().into(),
        lane: novarocks_rpc_codec::rpc::CoordinatorRpcLane::Submission,
    });
    let old = runtime.begin_dial(key.clone()).unwrap();
    runtime.invalidate_pools(&key.key.peer);
    let replacement = runtime.begin_dial(key.clone()).unwrap();
    let (late_channel, _late_updates) = tonic::transport::Channel::balance_channel::<String>(1);
    assert!(old.publish(lane_channel(late_channel)).is_err());
    let (current_channel, _current_updates) =
        tonic::transport::Channel::balance_channel::<String>(1);
    let current = replacement.publish(lane_channel(current_channel)).unwrap();
    assert!(Arc::ptr_eq(
        runtime.cached_channel(&key).unwrap().generation(),
        current.generation()
    ));
    let mut other = key.clone();
    other.key.peer = novarocks_cluster_types::testkit::worker_process_id().into();
    let cancelled = runtime.begin_dial(other.clone()).unwrap();
    assert!(!runtime.begin_dial(other.clone()).unwrap().is_leader());
    drop(cancelled);
    assert!(runtime.begin_dial(other).is_ok());
    assert!(runtime.cached_channel(&key).is_some());
}

mod subscription_capacity;
