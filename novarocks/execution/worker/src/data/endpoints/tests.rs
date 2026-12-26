// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.
//! Which inputs a node execution holds, and what each kind of close does to
//! them.
use super::*;
use crate::data::tests::task;
use novarocks_execution::runtime::{
    exchange::TestEventObserver, task::io::exchange_unit::ExchangeUnitReceiverFrame,
};
use novarocks_execution::runtime::{
    exchange::{EndpointClose, ExchangeRefusal},
    task::io::exchange_unit::ExchangeDemandEntry,
};
use novarocks_execution_testkit::exchange::endpoint;
use std::sync::atomic::Ordering;

const NODE: i32 = 3;

fn node_id(node: i32) -> FragmentNodeId {
    FragmentNodeId::new(node)
}

fn one(id: u32) -> Arc<ExchangeReceiveEndpoint> {
    endpoint(task(id), NODE, 1, None).0
}

fn custody(inputs: &[Arc<ExchangeReceiveEndpoint>]) -> EndpointCustody {
    let custody = EndpointCustody::default();
    for input in inputs {
        custody.adopt(input.key().task, Box::new([input.clone()]));
    }
    custody
}

fn failure_stopped(endpoint: &ExchangeReceiveEndpoint) -> bool {
    !endpoint.is_open() && !endpoint.is_normally_closed()
}

#[test]
fn an_input_is_found_by_its_task_and_node_and_outlives_the_node() {
    let (first, streams) = endpoint(task(1), NODE, 1, None);
    let (sibling, _) = endpoint(task(1), NODE + 1, 1, None);
    let other = one(2);
    let custody = custody(std::slice::from_ref(&other));
    custody.adopt(task(1), Box::new([first.clone(), sibling.clone()]));
    // A Task without inputs has nothing to find.
    custody.adopt(task(3), Box::default());

    for (id, node, expected) in [
        (1, NODE, Some(&first)),
        (1, NODE + 1, Some(&sibling)),
        (2, NODE, Some(&other)),
        (2, NODE + 1, None),
        (3, NODE, None),
        (4, NODE, None),
    ] {
        let found = custody.find(task(id), node_id(node));
        assert_eq!(
            found.as_ref().map(Arc::as_ptr),
            expected.map(Arc::as_ptr),
            "Task {id} node {node}"
        );
    }

    // A request that found its input before the node left still gets an answer.
    let found = custody.find(task(1), node_id(NODE)).unwrap();
    custody.seal(EndpointSeal::Aborted);
    drop(custody);
    let answer = found.register(ExchangeDemandEntry::test_backlog(streams[0], 1, 0, 4));
    assert!(matches!(answer, Err(ExchangeRefusal::FailureStopped)));
}

#[test]
fn a_release_leaves_held_inputs_to_their_tasks_and_stops_a_late_one() {
    let (open, closed, late) = (one(1), one(2), one(3));
    closed.shut(EndpointClose::Normal);
    let custody = custody(&[open.clone(), closed.clone()]);
    custody.seal(EndpointSeal::Released);
    assert!(open.is_open());
    assert!(closed.is_normally_closed());
    assert!(custody.retains_normal_close());

    custody.adopt(task(3), Box::new([late.clone()]));
    assert!(failure_stopped(&late));
    assert!(custody.find(task(3), node_id(NODE)).is_some());
}

#[test]
fn an_abort_stops_every_input_even_after_a_release_and_a_normal_close() {
    for released in [false, true] {
        let (open, closed, late) = (one(1), one(2), one(3));
        closed.shut(EndpointClose::Normal);
        let custody = custody(&[open.clone(), closed.clone()]);
        if released {
            custody.seal(EndpointSeal::Released);
        }
        custody.seal(EndpointSeal::Aborted);
        custody.adopt(task(3), Box::new([late.clone()]));
        // The Task's own close and a later release cannot undo the stop.
        custody.seal(EndpointSeal::Released);
        open.shut(EndpointClose::Normal);
        for endpoint in [&open, &closed, &late] {
            assert!(failure_stopped(endpoint), "released first: {released}");
        }
        assert!(!custody.retains_normal_close());
    }
}

#[test]
fn retention_counts_tasks_whose_inputs_are_all_closed() {
    let (first, _) = endpoint(task(1), NODE, 1, None);
    let (second, _) = endpoint(task(1), NODE + 1, 2, None);
    let other = one(2);
    let custody = custody(std::slice::from_ref(&other));
    custody.adopt(task(1), Box::new([first.clone(), second.clone()]));
    custody.adopt(task(3), Box::default());
    let records = || custody.try_retention().unwrap().records;
    assert_eq!(records(), 0);
    assert!(!custody.retains_normal_close());

    first.shut(EndpointClose::Normal);
    assert_eq!(records(), 0);
    assert!(!custody.retains_normal_close());
    second.shut(EndpointClose::Normal);
    assert_eq!(records(), 1);
    assert!(custody.retains_normal_close());
    let one_task = custody.try_retention().unwrap().metadata_bytes_estimate;
    assert_eq!(
        one_task,
        first.retained_bytes_estimate() + second.retained_bytes_estimate()
    );

    other.shut(EndpointClose::FailureStop);
    assert_eq!(records(), 2);
    let held = custody.lock();
    assert_eq!(custody.try_retention(), None);
    drop(held);
}

#[test]
fn pages_of_open_streams_cross_tasks_in_order_and_skip_closed_inputs() {
    let (first, mut streams) = endpoint(task(1), NODE, 3, None);
    let (second, more) = endpoint(task(2), NODE, 2, None);
    let closed = one(3);
    closed.shut(EndpointClose::Normal);
    streams.extend(more);
    streams.sort();
    let custody = custody(&[second, closed, first]);
    let source = task(1).worker_process_id();
    let page = |after, limit| -> Vec<_> {
        open_page(custody.all().into_iter(), source, after, limit)
            .iter()
            .map(|observation| observation.stream)
            .collect()
    };
    assert_eq!(page(None, 2), streams[..2]);
    assert_eq!(page(Some(streams[1]), 2), streams[2..4]);
    assert_eq!(page(Some(streams[3]), 2), streams[4..]);
    assert!(page(Some(streams[4]), 2).is_empty());
}

/// Holds a delivery at the moment its first unit was taken.

struct HeldDelivery {
    reached: std::sync::atomic::AtomicBool,
    gate: std::sync::Barrier,
}
impl std::fmt::Debug for HeldDelivery {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("HeldDelivery")
    }
}
impl TestEventObserver for HeldDelivery {
    fn is_active(&self) -> bool {
        true
    }
    fn observe(&self, event: &str) {
        if event.contains(novarocks_observation_markers::EXCHANGE_UNIT_APPLIED) {
            self.reached.store(true, Ordering::Release);
            self.gate.wait();
        }
    }
}

#[tokio::test(start_paused = true)]
async fn the_node_seals_an_endpoint_without_waiting_for_a_delivery_in_progress() {
    let held = Arc::new(HeldDelivery {
        reached: Default::default(),
        gate: std::sync::Barrier::new(2),
    });
    let (input, streams) = endpoint(task(1), 3, 1, Some(held.clone()));
    let inputs = custody(std::slice::from_ref(&input));
    let demand = ExchangeDemandEntry::test_backlog(streams[0], 1, 0, 4);
    assert_eq!(input.register(demand).unwrap().facts.credit_end_offset, 4);
    let unit = ExchangeUnitReceiverFrame::test_single_unit(
        streams[0],
        1,
        1,
        0,
        bytes::Bytes::from_static(b"unit"),
        false,
    );
    let receiver = input.clone();
    let delivery = std::thread::spawn(move || receiver.deliver(unit));
    while !held.reached.load(Ordering::Acquire) {
        tokio::task::yield_now().await;
    }
    inputs.seal(EndpointSeal::Aborted);
    assert!(!input.is_open());
    held.gate.wait();
    assert!(matches!(
        delivery.join().unwrap(),
        Err(ExchangeRefusal::FailureStopped)
    ));
}
