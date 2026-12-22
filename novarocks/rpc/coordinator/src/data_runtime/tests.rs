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

use super::{RpcChannelKey, RpcChannelSlot, WorkerCalls};
use novarocks_rpc_trust::RpcClientTransport;

fn slot(key: RpcChannelKey) -> RpcChannelSlot {
    RpcChannelSlot { key, index: 0 }
}

fn lane_channel(
    channel: tonic::transport::Channel,
) -> novarocks_rpc_transport::rpc_lane::RpcLaneChannel {
    novarocks_rpc_transport::rpc_lane::RpcLaneChannel::new(
        channel,
        novarocks_rpc_transport::rpc_lane::RpcLane::Submission,
        None,
    )
}

fn data_runtime(handle: tokio::runtime::Handle) -> WorkerCalls {
    let trust = RpcTrust::new(
        DeploymentId::parse("coordinator-test").expect("deployment"),
        ValidatedSharedSecret::new(SecretValue::new("0123456789abcdef0123456789abcdef"))
            .expect("secret"),
        RpcCallerSubject::parse("fe@127.0.0.1:19040").expect("subject"),
        RpcTransportMode::Disabled,
    );
    WorkerCalls::new_with_rpc_trust(
        handle,
        Arc::new(trust),
        RpcClientTransport::plaintext(),
        TransportBudget::DEFAULT,
    )
    .expect("the default task transport budget is valid")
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
        dials.push((target.clone(), runtime.reserve_test_dial(target).unwrap()));
    }
    let (first, dial) = dials.remove(0);
    let (channel, _updates) = tonic::transport::Channel::balance_channel::<String>(1);
    let original = dial.publish(&runtime, lane_channel(channel)).unwrap();
    assert!(runtime.cached_channel(&first).is_some());
    assert_eq!(runtime.channels.lock().pools.len(), 321);
    runtime.invalidate_channel(&first.key.endpoint);
    assert!(runtime.cached_channel(&first).is_none());
    drop(original);
    runtime.close_rpc_outgoing().unwrap();
    assert!(runtime.channels.lock().pools.is_empty());
    assert!(dials.iter().all(|(_, dial)| dial.wait.is_retired()));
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
    let original_dial = runtime.reserve_test_dial(dialing_slot.clone()).unwrap();
    let waiter = runtime.reserve_test_dial(dialing_slot.clone()).unwrap();
    runtime.close_rpc_outgoing().unwrap();
    let (late, _updates) = tonic::transport::Channel::balance_channel::<String>(1);
    let rejected = original_dial.publish(&runtime, lane_channel(late)).is_err();
    let retired_ready = escaped
        .generation()
        .retired
        .load(std::sync::atomic::Ordering::Acquire);
    let retired_waiter = waiter.wait.is_retired() && waiter.wait.result(&runtime).is_err();
    let not_cached = runtime.cached_channel(&ready_slot).is_none();
    let refused =
        runtime.select_slot(&key).is_err() && runtime.reserve_test_dial(dialing_slot).is_err();
    let empty = runtime.channels.lock().pools.is_empty();
    runtime.close_rpc_outgoing().unwrap();
    drop(waiter);
    drop(escaped);
    assert!(rejected && retired_ready && retired_waiter && not_cached && refused && empty);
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
    let old = runtime.reserve_test_dial(key.clone()).unwrap();
    runtime.invalidate_pools(&key.key.peer);
    let replacement = runtime.reserve_test_dial(key.clone()).unwrap();
    let (late_channel, _late_updates) = tonic::transport::Channel::balance_channel::<String>(1);
    assert!(old.publish(&runtime, lane_channel(late_channel)).is_err());
    let (current_channel, _current_updates) =
        tonic::transport::Channel::balance_channel::<String>(1);
    let current = replacement
        .publish(&runtime, lane_channel(current_channel))
        .unwrap();
    assert!(Arc::ptr_eq(
        runtime.cached_channel(&key).unwrap().generation(),
        current.generation()
    ));
    let mut other = key.clone();
    other.key.peer = novarocks_cluster_types::testkit::worker_process_id().into();
    let first = runtime.reserve_test_dial(other.clone()).unwrap();
    let second = runtime.reserve_test_dial(other.clone()).unwrap();
    assert!(second.job.is_none());
    drop(first.wait);
    let third = runtime.reserve_test_dial(other.clone()).unwrap();
    assert!(third.job.is_none());
    drop(first.job);
    for waiting in [second.wait, third.wait] {
        assert!(matches!(
            waiting.acquire(&runtime).await,
            Err(super::ChannelAcquisitionError::LocalInternal(_))
        ));
    }
    assert!(runtime.reserve_test_dial(other).unwrap().job.is_some());
    assert!(runtime.cached_channel(&key).is_some());
}

mod subscription_capacity;

#[tokio::test(start_paused = true)]
async fn completion_at_the_original_deadline_cannot_publish_a_ready_connection() {
    let runtime = data_runtime(tokio::runtime::Handle::current());
    let slot = slot(RpcChannelKey {
        short_read: false,
        endpoint: RpcEndpoint::from_host_port("be.example", 19040).unwrap(),
        peer: novarocks_cluster_types::testkit::worker_process_id().into(),
        lane: novarocks_rpc_codec::rpc::CoordinatorRpcLane::Submission,
    });
    let dial = runtime.reserve_test_dial(slot.clone()).unwrap();
    let (channel, _updates) = tonic::transport::Channel::balance_channel::<String>(1);
    tokio::time::advance(
        dial.job
            .as_ref()
            .unwrap()
            .deadline
            .duration_since(tokio::time::Instant::now()),
    )
    .await;
    let failure = dial.publish(&runtime, lane_channel(channel)).err().unwrap();
    assert!(matches!(
        failure,
        super::ChannelAcquisitionError::RetryableNetwork(_)
    ));
    assert!(failure.to_string().contains("deadline"));
    assert!(runtime.cached_channel(&slot).is_none());
    let (channel, _updates) = tonic::transport::Channel::balance_channel::<String>(1);
    runtime.cache_channel(slot.clone(), channel);
    assert!(runtime.cached_channel(&slot).is_some());
}

#[tokio::test]
async fn a_shared_construction_refusal_is_final_only_for_its_generation() {
    let runtime = data_runtime(tokio::runtime::Handle::current());
    let slot = slot(RpcChannelKey {
        short_read: false,
        endpoint: RpcEndpoint::from_host_port("be.example", 19040).unwrap(),
        peer: novarocks_cluster_types::testkit::worker_process_id().into(),
        lane: novarocks_rpc_codec::rpc::CoordinatorRpcLane::Submission,
    });
    let a = runtime.reserve_test_dial(slot.clone()).unwrap();
    let b = runtime.reserve_test_dial(slot.clone()).unwrap();
    a.job
        .unwrap()
        .finish(Err(super::ChannelAcquisitionError::fatal(
            "construct endpoint",
        )));
    let (channel, _updates) = tonic::transport::Channel::balance_channel::<String>(1);
    runtime.cache_channel(slot.clone(), channel);
    for wait in [a.wait, b.wait] {
        assert!(
            matches!(wait.acquire(&runtime).await, Err(super::ChannelAcquisitionError::Fatal(error)) if error == "construct endpoint")
        );
    }
    assert!(runtime.cached_channel(&slot).is_some());
}

/// Run the actual private slot transition and receiver drop, with Loom
/// scheduling points at the synchronous boundaries of each operation.
#[test]
#[ignore = "Loom model runs in full verification"]
fn loom_publication_races_last_waiter_and_replacement_without_pinning_the_channel() {
    use std::sync::atomic::{AtomicU8, Ordering::SeqCst};
    const ABANDONED: u8 = 1;
    const READY: u8 = 2;
    const REPLACED: u8 = 4;
    const PUBLISHED_BEFORE_RETIREMENT: u8 = 8;
    let coverage = Arc::new(AtomicU8::new(0));
    for replace in [true, false] {
        let seen = coverage.clone();
        loom::model(move || {
            let io = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            let _entered = io.enter();
            let runtime = data_runtime(io.handle().clone());
            let slot = slot(RpcChannelKey {
                short_read: false,
                endpoint: RpcEndpoint::from_host_port("be.example", 19040).unwrap(),
                peer: novarocks_cluster_types::testkit::worker_process_id().into(),
                lane: novarocks_rpc_codec::rpc::CoordinatorRpcLane::Submission,
            });
            let pending = runtime.reserve_test_dial(slot.clone()).unwrap();

            let (channel, _updates) = tonic::transport::Channel::balance_channel::<String>(1);
            let channel = lane_channel(channel);
            let ordering = loom::sync::Arc::new(loom::sync::atomic::AtomicUsize::new(0));
            let publish = ordering.clone();
            let worker = loom::thread::spawn(move || {
                publish.fetch_add(1, SeqCst);
                pending.job.unwrap().finish(Ok(channel));
            });
            ordering.fetch_add(1, SeqCst);
            if replace {
                let published = runtime.cached_channel(&slot).is_some();
                runtime.invalidate_pools(&slot.key.peer);
                ordering.fetch_add(1, SeqCst);
                let (new, _updates) = tonic::transport::Channel::balance_channel::<String>(1);
                let successor = runtime.cache_channel(slot.clone(), new);
                worker.join().unwrap();
                assert!(pending.wait.result(&runtime).is_err());
                assert!(
                    successor.same_generation_for_test(&runtime.cached_channel(&slot).unwrap())
                );
                seen.fetch_or(
                    if published {
                        PUBLISHED_BEFORE_RETIREMENT
                    } else {
                        REPLACED
                    },
                    SeqCst,
                );
            } else {
                let published = runtime.cached_channel(&slot).is_some();
                drop(pending.wait);
                worker.join().unwrap();
                assert_eq!(runtime.cached_channel(&slot).is_some(), published);
                seen.fetch_or(if published { READY } else { ABANDONED }, SeqCst);
            }
        });
    }
    assert_eq!(
        coverage.load(SeqCst),
        ABANDONED | READY | REPLACED | PUBLISHED_BEFORE_RETIREMENT
    );
}
