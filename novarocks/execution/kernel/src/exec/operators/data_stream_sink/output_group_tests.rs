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
use crate::exec::pipeline::driver_step::WorkPages;
use novarocks_connector_api::connector::ScanOutputPolicy;
use novarocks_local_program::{
    ExchangeInputOrder, LimitScope, ProgramNodeId, ProgramNodeKind, StreamBatching,
};
use std::num::{NonZeroU32, NonZeroUsize};
use std::sync::Barrier;

fn policy(rows: u32, order: ExchangeInputOrder) -> StreamOutputPolicy {
    StreamOutputPolicy {
        policy: ScanOutputPolicy {
            max_rows: NonZeroU32::new(rows).unwrap(),
            soft_target_new_column_bytes: 1024 * 1024,
        },
        order,
        ..StreamOutputPolicy::TEST
    }
}

fn pair(
    fixture: &Fixture,
    policy: StreamOutputPolicy,
    partition_type: DataStreamPartitionType,
    destinations: Vec<TaskDestination>,
) -> (DataStreamSinkOperator, DataStreamSinkOperator) {
    let mut first = make_test_operator(fixture);
    first.output_policy = policy;
    first.input.output_partition_type = partition_type;
    first.input.destinations = destinations;
    prepare_driver_pair(fixture, first)
}

#[test]
fn partition_budget_uses_effective_groups_and_task_policy() {
    let engine = novarocks_connector_api::connector::ENGINE_OUTPUT_POLICY;
    let budget = crate::runtime::execution_runtime::DEFAULT_PARTITIONING_BUFFER_BYTES;
    for (destinations, expected_bytes) in [(1, 1_048_576), (48, 699_050), (256, 131_072)] {
        let group = output_groups::group_output_policy(
            engine,
            budget,
            NonZeroUsize::new(destinations).unwrap(),
        );
        assert_eq!(group.max_rows, engine.max_rows);
        assert_eq!(group.soft_target_new_column_bytes, expected_bytes);
    }
    let custom = ScanOutputPolicy {
        max_rows: NonZeroU32::new(60).unwrap(),
        soft_target_new_column_bytes: 3,
    };
    let groups = NonZeroUsize::new(256).unwrap();
    assert_eq!(
        output_groups::group_output_policy(custom, budget, groups),
        custom
    );
    let tiny = output_groups::group_output_policy(custom, 2, groups);
    assert_eq!(tiny.max_rows, custom.max_rows);
    assert_eq!(tiny.soft_target_new_column_bytes, 1);
}

#[test]
fn round_robin_with_one_destination_moves_one_full_batch_and_reuses_the_group() {
    let fixture = Fixture::new();
    let (mut a, mut b) = pair(
        &fixture,
        policy(60, ExchangeInputOrder::Unordered),
        DataStreamPartitionType::Random,
        vec![make_test_destination(&fixture)],
    );
    let profile = crate::runtime::profile::OperatorProfiles::new(
        crate::runtime::profile::RuntimeProfile::new("Shared Exchange"),
    );
    a.set_profiles(profile.clone());
    b.set_profiles(profile.clone());
    for n in 0..59 {
        let driver = if n % 2 == 0 { &mut a } else { &mut b };
        let step = driver
            .consume_for_test(&fixture.state(), typed_int64_chunk_from(n, 1))
            .unwrap();
        assert!(matches!(step.next, NextStep::NeedInput));
        assert!(driver.held.is_empty());
    }
    let step = b
        .consume_for_test(&fixture.state(), typed_int64_chunk_from(59, 1))
        .unwrap();
    assert!(matches!(step.next, NextStep::Runnable));
    assert_eq!(b.held.len(), 1);
    assert_eq!(fixture.transport().call_count(), 0);
    assert!(!b.input_admissible());
    assert!(a.input_admissible());
    a.consume_for_test(&fixture.state(), typed_int64_chunk_from(60, 1))
        .unwrap();
    b.poll_for_test(&fixture.state()).unwrap();
    assert_eq!(
        all_int64_units(&a, &fixture),
        vec![(0..60).collect::<Vec<_>>()]
    );
    assert!(matches!(
        b.finish_for_test(&fixture.state()).unwrap().next,
        NextStep::Finished
    ));
    assert!(fixture.transport().take_ends().is_empty());
    assert!(matches!(
        a.finish_for_test(&fixture.state()).unwrap().next,
        NextStep::Runnable
    ));
    assert_eq!(all_int64_units(&a, &fixture).last(), Some(&vec![60]));
    a.poll_for_test(&fixture.state()).unwrap();
    assert_eq!(fixture.transport().take_ends().len(), 1);
    assert_eq!(profile.common.counter_value("UnitsPublished"), Some(2));
    assert_eq!(profile.common.counter_value("RowsPublished"), Some(61));
}

#[test]
fn interleaved_driver_threads_contribute_to_one_broadcast_batch() {
    let fixture = Fixture::new();
    let (a, b) = pair(
        &fixture,
        policy(60, ExchangeInputOrder::Unordered),
        DataStreamPartitionType::Unpartitioned,
        vec![
            destination_with_task_id(&fixture, 21),
            destination_with_task_id(&fixture, 22),
        ],
    );
    let meet = Barrier::new(2);
    let (a, b) = std::thread::scope(|scope| {
        let run = |mut driver: DataStreamSinkOperator, base| {
            for row in base..base + 30 {
                meet.wait();
                driver
                    .consume_for_test(&fixture.state(), typed_int64_chunk_from(row, 1))
                    .unwrap();
            }
            driver
        };
        let first = scope.spawn(move || run(a, 0));
        let second = scope.spawn(move || run(b, 30));
        (first.join().unwrap(), second.join().unwrap())
    });
    assert_eq!(a.held.len() + b.held.len(), 1);
    let mut full = if a.held.is_empty() { b } else { a };
    full.poll_for_test(&fixture.state()).unwrap();
    let frames = fixture.transport().frames();
    assert_eq!(frames.len(), 2);
    assert_ne!(frames[0].receiver.stream, frames[1].receiver.stream);
    for frame in frames {
        assert_eq!(frame.receiver.units.len(), 1);
        let mut rows = decoded_int64_rows(&full, &frame.receiver.units[0].payload);
        rows.sort_unstable();
        assert_eq!(rows, (0..60).collect::<Vec<_>>());
    }
}

#[test]
fn ordered_streams_batch_each_driver_in_append_order() {
    let fixture = Fixture::new();
    let (mut a, mut b) = pair(
        &fixture,
        policy(2, ExchangeInputOrder::OrderedPerStream),
        DataStreamPartitionType::Unpartitioned,
        vec![make_test_destination(&fixture)],
    );
    for row in 0..4 {
        a.consume_for_test(&fixture.state(), typed_int64_chunk_from(row, 1))
            .unwrap();
        b.consume_for_test(&fixture.state(), typed_int64_chunk_from(row + 10, 1))
            .unwrap();
    }
    assert_eq!(a.held.len(), 2);
    assert_eq!(b.held.len(), 2);
    assert!(a.groups().shared.is_empty());
    b.poll_for_test(&fixture.state()).unwrap();
    a.poll_for_test(&fixture.state()).unwrap();
    a.poll_for_test(&fixture.state()).unwrap();
    b.poll_for_test(&fixture.state()).unwrap();
    assert_eq!(
        all_int64_units(&a, &fixture),
        vec![vec![10, 11], vec![0, 1], vec![2, 3], vec![12, 13]]
    );
}

#[test]
fn direct_small_partial_limit_publishes_before_either_driver_finishes() {
    let fixture = Fixture::new();
    let order = ExchangeInputOrder::Unordered;
    let pages = WorkPages::new(policy(3, order).policy);
    let for_root = |root: &ProgramNodeKind| {
        StreamOutputPolicy::for_root(pages, order, StreamBatching::Coalesce, root)
    };
    let limit = |scope, limit| ProgramNodeKind::Limit {
        input: ProgramNodeId::new(0),
        limit,
        offset: 0,
        scope,
    };
    for n in [2, 3] {
        assert!(for_root(&limit(LimitScope::PerInstance, Some(n))).seal_after_append());
    }
    for root in [
        limit(LimitScope::PerInstance, Some(4)),
        limit(LimitScope::PerInstance, None),
        limit(LimitScope::WholeInput, Some(2)),
        ProgramNodeKind::Project {
            input: ProgramNodeId::new(1),
            is_subordinate: false,
            validate_final_result_input: false,
            exprs: Vec::new(),
            expr_slot_ids: Vec::new(),
            expr_slot_schemas: None,
            output_indices: None,
        },
    ] {
        assert!(!for_root(&root).seal_after_append());
    }
    let eager = for_root(&limit(LimitScope::PerInstance, Some(3)));
    let (mut a, mut b) = pair(
        &fixture,
        eager,
        DataStreamPartitionType::Unpartitioned,
        vec![make_test_destination(&fixture)],
    );
    assert_eq!(a.groups().shared.len(), 1);
    for (n, sink) in [(5, &mut a), (6, &mut b)] {
        sink.consume_for_test(&fixture.state(), typed_int64_chunk_from(n, 1))
            .unwrap();
        sink.poll_for_test(&fixture.state()).unwrap();
        assert!(!sink.finishing.load(Ordering::Acquire));
    }
    let sequences = fixture
        .transport()
        .frames()
        .iter()
        .flat_map(|frame| {
            frame
                .receiver
                .units
                .iter()
                .map(|unit| unit.range.sequence.get())
                .collect::<Vec<_>>()
        })
        .collect::<Vec<_>>();
    assert_eq!(sequences, vec![1, 2]);
    assert_eq!(all_int64_units(&a, &fixture), vec![vec![5], vec![6]]);
}

#[test]
fn merged_input_batches_are_private_and_keep_sender_order() {
    let fixture = Fixture::new();
    let (mut sender, _other) = pair(
        &fixture,
        policy(2, ExchangeInputOrder::MergeSorted),
        DataStreamPartitionType::Unpartitioned,
        vec![make_test_destination(&fixture)],
    );
    assert!(sender.groups().shared.is_empty());
    for row in [7, 7, 4, 2] {
        sender
            .consume_for_test(&fixture.state(), typed_int64_chunk_from(row, 1))
            .unwrap();
    }
    assert_eq!(sender.held.len(), 2);
    sender.poll_for_test(&fixture.state()).unwrap();
    sender.poll_for_test(&fixture.state()).unwrap();
    assert_eq!(
        all_int64_units(&sender, &fixture),
        vec![vec![7, 7], vec![4, 2]]
    );
}
