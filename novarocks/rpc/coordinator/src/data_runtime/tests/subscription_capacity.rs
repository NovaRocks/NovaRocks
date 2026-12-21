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

use super::super::*;
use super::data_runtime;
use novarocks_rpc_codec::rpc::RpcMethod;
use novarocks_rpc_transport::rpc_lane::{RpcLane, SelectedRpcCall};

fn long_key() -> RpcChannelKey {
    RpcChannelKey {
        short_read: false,
        endpoint: RpcEndpoint::from_host_port("be.example", 19040).unwrap(),
        peer: novarocks_cluster_types::testkit::worker_process_id().into(),
        lane: CoordinatorRpcLane::Observation,
    }
}
fn channel(runtime: &WorkerCalls) -> RpcLaneChannel {
    let channel = tonic::transport::Endpoint::from_static("http://127.0.0.1:1").connect_lazy();
    RpcLaneChannel::new(
        channel,
        RpcLane::Observation,
        Some(runtime.transport_admission()),
    )
}
fn fill_base(runtime: &WorkerCalls, key: &RpcChannelKey) -> Vec<SelectedRpcCall> {
    let mut calls = Vec::new();
    let opening = runtime.open_subscription(key.clone()).unwrap();
    for index in 0..coordinator_lane_connections(key.lane) {
        let SubscriptionRoute::Dial(dial, _) = opening.route().unwrap() else {
            panic!("cold position")
        };
        assert_eq!(dial.wait.slot().index, index);
        let c = dial.publish(runtime, channel(runtime)).unwrap();
        for _ in 0..c.channel().stream_limit() {
            calls.push(c.channel().try_select_subscription().unwrap().unwrap());
        }
        assert!(c.channel().try_select_subscription().unwrap().is_none());
    }
    calls
}
async fn bind(
    opening: &subscription::SubscriptionOpening<'_>,
    c: &CachedRpcChannel,
) -> novarocks_rpc_transport::rpc_lane::ReservedRpcCall {
    let selected = c.channel().try_select_subscription().unwrap().unwrap();
    let mut call = selected
        .reserve(RpcMethod::SubscribeTaskStatus)
        .await
        .unwrap();
    opening.bind(c, &mut call).unwrap();
    call
}
#[tokio::test]
async fn full_pool_shares_one_expansion_and_last_physical_position_reclaims_it() {
    let runtime = data_runtime(tokio::runtime::Handle::current());
    let key = long_key();
    let base = coordinator_lane_connections(key.lane);
    let _holders = fill_base(&runtime, &key);
    let a = runtime.open_subscription(key.clone()).unwrap();
    let b = runtime.open_subscription(key.clone()).unwrap();
    let SubscriptionRoute::Dial(first, _) = a.route().unwrap() else {
        panic!("full pool")
    };
    let SubscriptionRoute::Dial(join, _) = b.route().unwrap() else {
        panic!("full pool")
    };
    assert!(first.job.is_some() && join.job.is_none());
    assert_eq!(first.wait.slot().index, base);
    let c = first.publish(&runtime, channel(&runtime)).unwrap();
    let sibling = join.wait.acquire(&runtime).await.unwrap();
    assert!(Arc::ptr_eq(c.generation(), sibling.generation()));
    let one = bind(&a, &c).await;
    let two = bind(&b, &sibling).await;
    drop((a, b, one));
    assert_eq!(runtime.cached_connections(&key), base + 1);
    drop(two);
    assert!(c.is_retired());
    assert_eq!(runtime.cached_connections(&key), base);
}
#[tokio::test]
async fn failed_expansion_reuses_its_slot_without_evicting_the_replacement() {
    let runtime = data_runtime(tokio::runtime::Handle::current());
    let key = long_key();
    let _holders = fill_base(&runtime, &key);
    let a = runtime.open_subscription(key.clone()).unwrap();
    let SubscriptionRoute::Dial(first, _) = a.route().unwrap() else {
        panic!("full pool")
    };
    let SubscriptionRoute::Dial(join, _) = a.route().unwrap() else {
        panic!("full pool")
    };
    let slot = first.wait.slot().clone();
    first
        .job
        .unwrap()
        .finish(Err(ChannelAcquisitionError::retryable_network(
            "test dial failed",
        )));
    assert!(join.wait.acquire(&runtime).await.is_err());
    let SubscriptionRoute::Dial(redial, _) = a.route().unwrap() else {
        panic!("retry")
    };
    assert_eq!(redial.wait.slot().index, slot.index);
    let old = redial.publish(&runtime, channel(&runtime)).unwrap();
    let held = bind(&a, &old).await;
    assert!(runtime.invalidate_channel_if_current(&old));
    let SubscriptionRoute::Dial(next, _) = a.route().unwrap() else {
        panic!("replacement")
    };
    let new = next.publish(&runtime, channel(&runtime)).unwrap();
    assert_eq!(new.slot().index, slot.index);
    drop(held);
    assert!(!new.is_retired());
    assert!(matches!(a.route(), Ok(SubscriptionRoute::Ready(_))));
    drop(a);
    assert!(runtime.cached_channel(&slot).is_none());
}
#[tokio::test]
async fn returned_position_wins_and_invalidation_fences_old_openers() {
    let runtime = data_runtime(tokio::runtime::Handle::current());
    let key = long_key();
    let mut holders = fill_base(&runtime, &key);
    let opening = runtime.open_subscription(key.clone()).unwrap();
    let SubscriptionRoute::Dial(first, _) = opening.route().unwrap() else {
        panic!("full pool")
    };
    drop(holders.pop().unwrap());
    let SubscriptionRoute::Ready(c) = opening.route().unwrap() else {
        panic!("returned position")
    };
    assert!(c.slot().index < coordinator_lane_connections(key.lane));
    drop(first.wait);
    drop(opening);
    first.job.unwrap().finish(Ok(channel(&runtime)));
    let base = coordinator_lane_connections(key.lane);
    assert_eq!(runtime.cached_connections(&key), base);
    assert_eq!(runtime.channels.lock().pools[&key].rows.len(), base);
    let opening = runtime.open_subscription(key.clone()).unwrap();
    runtime.invalidate_pools(&key.peer);
    assert!(opening.route().is_err());
    assert!(matches!(
        runtime.open_subscription(key).unwrap().route(),
        Ok(SubscriptionRoute::Dial(..))
    ));
}

/// Observe the original extension row after the last opener exits, even
/// when its receiver has not yet been dropped by the driver.
#[tokio::test]
async fn completing_expansion_rechecks_openers_before_caching_an_idle_extension() {
    let runtime = data_runtime(tokio::runtime::Handle::current());
    let key = long_key();
    let base = coordinator_lane_connections(key.lane);
    let _holders = fill_base(&runtime, &key);
    let opening = runtime.open_subscription(key.clone()).unwrap();
    let SubscriptionRoute::Dial(first, _) = opening.route().unwrap() else {
        panic!("full pool")
    };
    drop(opening);
    first.job.unwrap().finish(Ok(channel(&runtime)));
    assert!(first.wait.acquire(&runtime).await.is_err());
    assert_eq!(runtime.cached_connections(&key), base);
    assert_eq!(runtime.channels.lock().pools[&key].rows.len(), base);
}

#[tokio::test]
async fn returned_stream_slot_does_not_cancel_another_openers_expansion() {
    let runtime = data_runtime(tokio::runtime::Handle::current());
    let key = long_key();
    let base = coordinator_lane_connections(key.lane);
    let mut holders = fill_base(&runtime, &key);
    let first = runtime.open_subscription(key.clone()).unwrap();
    let sibling = runtime.open_subscription(key.clone()).unwrap();
    let SubscriptionRoute::Dial(expansion, _) = first.route().unwrap() else {
        panic!("full pool")
    };
    let SubscriptionRoute::Dial(waiting, _) = sibling.route().unwrap() else {
        panic!("full pool")
    };
    assert!(waiting.job.is_none());
    drop(holders.pop().unwrap());
    let SubscriptionRoute::Ready(old) = first.route().unwrap() else {
        panic!("returned stream position")
    };
    let old_call = bind(&first, &old).await;
    drop((expansion.wait, first));
    expansion.job.unwrap().finish(Ok(channel(&runtime)));
    let new = waiting.wait.acquire(&runtime).await.unwrap();
    assert_eq!(new.slot().index, base);
    let new_call = bind(&sibling, &new).await;
    drop(sibling);
    assert_eq!(runtime.cached_connections(&key), base + 1);
    drop(new_call);
    assert!(new.is_retired());
    assert!(!old.is_retired());
    assert_eq!(runtime.cached_connections(&key), base);
    drop(old_call);
}
