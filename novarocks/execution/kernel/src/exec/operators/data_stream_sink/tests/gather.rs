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
use novarocks_local_program::StreamBatching;
use std::num::NonZeroU32;
use std::sync::Barrier;

fn gather(fixture: &Fixture, max_rows: u32) -> DataStreamSinkOperator {
    let mut sink = make_test_operator(fixture);
    sink.output_policy = StreamOutputPolicy {
        batching: StreamBatching::PromptGather,
        ..StreamOutputPolicy::TEST
    };
    sink.output_policy.policy.max_rows = NonZeroU32::new(max_rows).unwrap();
    sink.input.destinations = vec![make_test_destination(fixture)];
    sink
}

#[test]
fn empty_input_only_sends_end() {
    let fixture = Fixture::new();
    let mut sink = gather(&fixture, 3);
    prepare_test_operator(&fixture, &mut sink);
    push_batch(&mut sink, &fixture, typed_int64_chunk(0));
    finish_without_wait(&mut sink, &fixture);
    let transport = fixture.transport();
    assert!(transport.frames().is_empty());
    let ends = transport.take_ends();
    assert_eq!(ends.len(), 1);
    assert_eq!(ends[0].1.sequence.get(), 1);
}

#[test]
fn short_input_waits_only_for_its_gate_while_another_driver_is_idle() {
    let fixture = Fixture::new();
    let mut sink = gather(&fixture, 60);
    gate_destinations(&mut sink, vec![make_test_destination(&fixture)]);
    let (mut first, mut idle) = prepare_driver_pair(&fixture, sink);
    let step = first
        .consume_for_test(&fixture.state(), typed_int64_chunk_from(7, 2))
        .unwrap();
    let NextStep::Wait(wait) = step.next else {
        panic!("the driver owes its short batch to the closed edge")
    };
    assert_eq!(first.held.len(), 1);
    assert!(fixture.transport().frames().is_empty());
    open_edges(&first, &[edge_id(1)]);
    assert!(wait.is_ready());
    advance(&mut first, &fixture);
    assert_eq!(all_int64_units(&first, &fixture), [vec![7, 8]]);
    assert!(first.input_admissible());
    finish_without_wait(&mut first, &fixture);
    assert!(fixture.transport().take_ends().is_empty());
    finish_without_wait(&mut idle, &fixture);
    assert_eq!(fixture.transport().take_ends()[0].1.sequence.get(), 2);
}

#[test]
fn blocked_segments_resume_before_end_or_drop_the_withdrawn_suffix() {
    for withdraw in [false, true] {
        let fixture = Fixture::new();
        let transport = fixture.transport();
        transport.withhold_grants();
        let mut sink = gather(&fixture, 2);
        sink.send_buffer = Arc::new(ExchangeSendBuffer::new(1, Arc::new(AtomicUsize::new(0))));
        let (mut sender, mut sibling) = prepare_driver_pair(&fixture, sink);
        push_batch(&mut sender, &fixture, typed_int64_chunk(5));
        assert_eq!(sender.held.len(), 3);
        advance(&mut sender, &fixture);
        assert_eq!(sender.held.len(), 2);
        assert!(!sender.input_admissible());
        let NextStep::Wait(wait) = sender.finish_for_test(&fixture.state()).unwrap().next else {
            panic!("the first publication holds the buffer")
        };
        finish_without_wait(&mut sibling, &fixture);
        assert!(transport.take_ends().is_empty());
        assert!(transport.frames().is_empty());
        assert_eq!(sender.held.len(), 2);
        transport.grant_pending();
        assert!(wait.is_ready());
        advance(&mut sender, &fixture);
        assert_eq!(all_int64_units(&sender, &fixture), [vec![0, 1], vec![2, 3]]);
        assert_eq!(sender.held.len(), 1);
        assert!(transport.take_ends().is_empty());
        if withdraw {
            cancel_edge(&sender, edge_id(1));
        }
        finish_without_wait(&mut sender, &fixture);
        assert!(sender.held.is_empty());
        assert_eq!(sender.send_buffer.snapshot().0, 0);
        let ends = transport.take_ends();
        if withdraw {
            assert!(ends.is_empty());
            assert_eq!(all_int64_units(&sender, &fixture), [vec![0, 1], vec![2, 3]]);
        } else {
            assert_eq!(
                all_int64_units(&sender, &fixture),
                [vec![0, 1], vec![2, 3], vec![4]]
            );
            assert_eq!(ends.len(), 1);
            assert_eq!(ends[0].1.sequence.get(), 4);
        }
    }
}

#[test]
fn concurrent_drivers_seal_variable_width_inputs_independently() {
    let fixture = Fixture::new();
    let text = |values: Vec<&str>| {
        let rows = values.len();
        crate::exec::chunk::typed_fixture::columns(
            &["v"],
            &[SlotId::new(1)],
            &[novarocks_scalar_types::FunctionValueType::new(
                DataType::Utf8,
                false,
            )],
            vec![Arc::new(StringArray::from(values))],
            rows,
        )
    };
    let left = text(vec!["a", "a longer value"]);
    let right = text(vec!["second driver", "b"]);
    let schema = left.chunk_schema_ref();
    let mut sink = gather(&fixture, 60);
    sink.frozen_output = Some(frozen_test_output(&schema));
    let (mut a, mut b) = prepare_driver_pair(&fixture, sink);
    assert!(a.groups().shared.is_empty());
    let meet = Barrier::new(2);
    let submit = |sink: &mut DataStreamSinkOperator, input| {
        meet.wait();
        push_batch(sink, &fixture, input);
        assert_eq!(sink.held.len(), 1);
    };
    std::thread::scope(|scope| {
        let first = scope.spawn(|| submit(&mut a, left));
        submit(&mut b, right);
        first.join().unwrap();
    });
    // Either driver can publish first, regardless of append order.
    advance(&mut b, &fixture);
    advance(&mut a, &fixture);
    let frames = fixture.transport().frames();
    let mut delivered = Vec::new();
    for unit in frames.iter().flat_map(|frame| &frame.receiver.units) {
        let chunks = crate::runtime::exchange::online_unit::decode(
            a.recipe.as_deref().unwrap(),
            &unit.payload,
            &schema,
            a.construction_factory.as_deref().unwrap(),
        )
        .unwrap();
        delivered.extend(partition_status_values(&chunks));
    }
    assert_eq!(
        delivered,
        [
            vec![Some("second driver".to_owned()), Some("b".to_owned())],
            vec![Some("a".to_owned()), Some("a longer value".to_owned())],
        ]
    );
    finish_without_wait(&mut a, &fixture);
    finish_without_wait(&mut b, &fixture);
    assert_eq!(fixture.transport().take_ends().len(), 1);
}
