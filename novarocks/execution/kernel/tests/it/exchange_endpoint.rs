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

//! What a receive endpoint answers in each of its three states, and that the
//! endpoints of different inputs never act on each other.

use bytes::Bytes;
use novarocks_execution::runtime::exchange::{
    EXCHANGE_ROUTE_NOT_HELD, EndpointClose, ExchangeReceiveEndpoint, ExchangeRefusal,
};
use novarocks_execution::runtime::task::io::exchange_unit::{
    EXCHANGE_ROUTE_FAILURE_STOP, ExchangeDemandEntry, ExchangeDemandOperation, ExchangeUnitPayload,
    ExchangeUnitReceiverFrame,
};
use novarocks_execution_testkit::exchange::endpoint;
use novarocks_execution_types::exchange_stream::{
    ExchangeAdmissionVerdict, ExchangeBacklog, ExchangeEnd, ExchangeStreamFacts,
    ExchangeUnitCloseDisposition, ExchangeUnitRange, ExchangeUnitSequence,
};
use novarocks_execution_types::failure::FailureProjection;
use novarocks_execution_types::{
    AttemptId, ExchangeSource, ExchangeStreamIdentity, FragmentNodeId, QueryExecutionId, QueryId,
    StageId, TaskId, TaskIdentity,
};
use std::sync::Arc;

const NODE: i32 = 3;

fn task(query: i64) -> TaskIdentity {
    TaskIdentity::new(
        QueryExecutionId::new(QueryId::new(42, query), AttemptId::new(1).unwrap()).unwrap(),
        StageId::new(2).unwrap(),
        TaskId::new(1).unwrap(),
        novarocks_cluster_types::testkit::worker_process_id(),
    )
}

/// An input with two senders. The first announced eight bytes and delivered
/// the first three, so five granted bytes are still on their way.
struct Input {
    endpoint: Arc<ExchangeReceiveEndpoint>,
    first: ExchangeStreamIdentity,
}

impl Input {
    fn new(task: TaskIdentity, node: i32) -> Self {
        let (endpoint, streams) = endpoint(task, node, 2, None);
        let first = streams[0];
        let granted = endpoint.register(backlog(first)).unwrap();
        assert_eq!(granted.facts.credit_end_offset, 8);
        let receipt = endpoint.deliver(unit(first, 1, 0, 3)).unwrap();
        assert_eq!(receipt.verdict, ExchangeAdmissionVerdict::Applied);
        Self { endpoint, first }
    }

    /// Every request a sender can make, valid and invalid alike.
    fn answers(&self) -> [Result<ExchangeStreamFacts, ExchangeRefusal>; 6] {
        let deliver = |frame| self.endpoint.deliver(frame).map(|receipt| receipt.facts);
        let register = |entry| self.endpoint.register(entry).map(|answer| answer.facts);
        [
            deliver(unit(self.first, 1, 0, 3)),
            deliver(unit(self.first, 2, 3, 5)),
            deliver(unit(self.first, 9, 900, 1)),
            register(backlog(self.first)),
            register(end(self.first, 3, 8)),
            register(end(self.first, 1, 0)),
        ]
    }

    fn assert_stopped(&self) {
        assert!(!self.endpoint.is_open() && !self.endpoint.is_normally_closed());
        for answer in self.answers() {
            let refusal = answer.unwrap_err();
            assert!(matches!(refusal, ExchangeRefusal::FailureStopped));
            assert_eq!(refusal.failure_fact(), EXCHANGE_ROUTE_FAILURE_STOP);
        }
    }

    fn assert_receiving(&self) {
        let receipt = self.endpoint.deliver(unit(self.first, 2, 3, 5)).unwrap();
        assert_eq!(receipt.facts.custody_through, 2);
        assert_eq!(receipt.facts.receiver_closed, None);
    }
}

fn backlog(stream: ExchangeStreamIdentity) -> ExchangeDemandEntry {
    ExchangeDemandEntry {
        stream,
        operation: ExchangeDemandOperation::Register(ExchangeBacklog {
            next_sequence: ExchangeUnitSequence::FIRST,
            start_offset: 0,
            pending_wire_bytes: 8,
            head_wire_bytes: 3,
            following_wire_lengths: vec![5],
        }),
    }
}

fn unit(
    stream: ExchangeStreamIdentity,
    sequence: u64,
    start: u64,
    bytes: usize,
) -> ExchangeUnitReceiverFrame {
    let range = ExchangeUnitRange {
        sequence: ExchangeUnitSequence::try_new(sequence).unwrap(),
        start_offset: start,
        wire_bytes: bytes as u64,
    };
    let payload = Bytes::from(vec![1; bytes]);
    ExchangeUnitReceiverFrame {
        stream,
        sender_count: 2,
        units: vec![ExchangeUnitPayload { range, payload }],
        terminal_end: None,
        backlog: None,
    }
}

fn end(stream: ExchangeStreamIdentity, sequence: u64, end_offset: u64) -> ExchangeDemandEntry {
    ExchangeDemandEntry {
        stream,
        operation: ExchangeDemandOperation::TerminalEnd(ExchangeEnd {
            sequence: ExchangeUnitSequence::try_new(sequence).unwrap(),
            end_offset,
        }),
    }
}

#[test]
fn a_stranger_is_not_routed_in_any_state_and_changes_nothing() {
    let close: [fn(&ExchangeReceiveEndpoint); 3] = [
        |_| {},
        |endpoint| endpoint.shut(EndpointClose::Normal),
        ExchangeReceiveEndpoint::fail_stop,
    ];
    for close in close {
        let input = Input::new(task(1), NODE);
        close(&input.endpoint);
        let known = input.first;
        let (source, destination) = (known.source(), known.destination());
        let other_task = |task: TaskIdentity| {
            TaskIdentity::new(
                task.query_execution_id(),
                task.stage_id(),
                TaskId::new(77).unwrap(),
                task.worker_process_id(),
            )
        };
        let stream = |source, destination, node| {
            ExchangeStreamIdentity::try_new(source, destination, FragmentNodeId::new(node)).unwrap()
        };
        let strangers = [
            stream(
                ExchangeSource::new(other_task(source.task()), 0),
                destination,
                NODE,
            ),
            stream(ExchangeSource::new(source.task(), 1), destination, NODE),
            stream(source, other_task(destination), NODE),
            stream(source, destination, NODE + 1),
        ];
        let wrong_count = ExchangeUnitReceiverFrame {
            sender_count: 3,
            ..unit(known, 1, 0, 3)
        };
        let mut refusals = vec![input.endpoint.deliver(wrong_count).unwrap_err()];
        for stranger in strangers {
            refusals.push(input.endpoint.deliver(unit(stranger, 1, 0, 3)).unwrap_err());
            refusals.push(input.endpoint.register(backlog(stranger)).unwrap_err());
        }
        for refusal in refusals {
            assert_eq!(refusal.failure_fact(), EXCHANGE_ROUTE_NOT_HELD);
        }
        if input.endpoint.is_open() {
            input.assert_receiving();
        }
    }
}

#[test]
fn a_normally_closed_input_answers_every_request_with_its_final_facts() {
    let input = Input::new(task(1), NODE);
    input.endpoint.shut(EndpointClose::Normal);
    let [last, ..] = input.answers();
    let last = last.unwrap();
    // The Unit that was granted but never arrived is not claimed either.
    assert_eq!(last.custody_through, 1);
    assert_eq!(last.observed_end_sequence, None);
    assert_eq!(
        last.receiver_closed,
        Some(ExchangeUnitCloseDisposition::Withdrawn)
    );
    // The job's failure path after a normal close changes nothing.
    input.endpoint.shut(EndpointClose::FailureStop);
    for answer in input.answers() {
        assert_eq!(answer.unwrap(), last);
    }
    let receipt = input.endpoint.deliver(unit(input.first, 2, 3, 5)).unwrap();
    assert_eq!(receipt.verdict, ExchangeAdmissionVerdict::Idempotent);
    let process = input.first.source().task().worker_process_id();
    input.endpoint.visit_open_streams(process, None, |open| {
        panic!("a closed input has no open stream: {open:?}")
    });
}

#[test]
fn a_stop_by_the_node_overrides_a_normal_close_and_refuses_every_request() {
    let stopped: [fn(&ExchangeReceiveEndpoint); 3] = [
        ExchangeReceiveEndpoint::fail_stop,
        |endpoint| endpoint.shut(EndpointClose::FailureStop),
        |endpoint| {
            endpoint.shut(EndpointClose::Normal);
            endpoint.fail_stop();
        },
    ];
    for stop in stopped {
        let input = Input::new(task(1), NODE);
        stop(&input.endpoint);
        input.assert_stopped();
        input.endpoint.shut(EndpointClose::Normal);
        input.assert_stopped();
    }
}

#[test]
fn inputs_of_other_queries_workers_and_nodes_close_independently() {
    // `task` mints a new Worker process each time.
    let one = task(1);
    let inputs = [
        Input::new(one, NODE),
        Input::new(one, NODE + 1),
        Input::new(task(1), NODE),
        Input::new(task(2), NODE),
    ];
    let [closed, sibling, other_worker, other_query] = &inputs;
    closed.endpoint.shut(EndpointClose::Normal);
    other_worker.endpoint.fail_stop();
    for foreign in [sibling, other_worker, other_query] {
        let refusal = closed.endpoint.deliver(unit(foreign.first, 1, 0, 3));
        assert_eq!(refusal.unwrap_err().failure_fact(), EXCHANGE_ROUTE_NOT_HELD);
    }
    assert!(closed.endpoint.is_normally_closed());
    other_worker.assert_stopped();
    sibling.assert_receiving();
    other_query.assert_receiving();
}

#[test]
fn local_merge_withdrawal_publishes_frozen_facts_before_task_cleanup() {
    use novarocks_execution::exec::chunk::ChunkSchema;
    use novarocks_execution::exec::pipeline::operator::input_construction::try_runtime_input_construction_factory;
    use novarocks_execution::exec::pipeline::pipeline::representation_construction_profile;
    use novarocks_execution::runtime::exchange::{
        ExchangeEndpointFactory, ExchangeEndpointInput, ExchangeKey,
    };
    use novarocks_execution::runtime::layout_probe::LayoutProbe;
    use novarocks_execution_types::{
        ExchangeDeliveryRequirement, ExchangeInbound, ExchangeInputOrder, ExchangeTopology,
    };
    use novarocks_scalar_types::ValueTypeStorageLifetime;

    let task = task(4);
    let node = FragmentNodeId::new(NODE);
    let sources = [0, 1].map(|ordinal| {
        let sender = TaskIdentity::new(
            task.query_execution_id(),
            StageId::new(99).unwrap(),
            TaskId::new(ordinal + 1).unwrap(),
            task.worker_process_id(),
        );
        ExchangeSource::new(sender, ordinal)
    });
    let inbound = ExchangeInbound::try_new(
        node,
        sources.to_vec(),
        ExchangeDeliveryRequirement::DemandDriven,
    )
    .unwrap();
    let topology = ExchangeTopology::try_new(Vec::new(), vec![inbound]).unwrap();
    let schema =
        Arc::new(ChunkSchema::try_new_typed(Vec::new(), ValueTypeStorageLifetime::pure()).unwrap());
    let factory = ExchangeEndpointFactory::default();
    let endpoint = factory
        .create(ExchangeEndpointInput {
            key: ExchangeKey {
                task,
                node_id: NODE,
            },
            inbound: Arc::clone(topology.inbound_index()),
            order: ExchangeInputOrder::MergeSorted,
            wire_schema: Arc::clone(&schema),
            local_schema: schema,
            creation_factory: try_runtime_input_construction_factory(
                representation_construction_profile().unwrap(),
                LayoutProbe::new("merge endpoint"),
                Arc::default(),
            )
            .unwrap(),
            control: Arc::default(),
            memory: None,
            #[cfg(novarocks_dev_controls)]
            observer: None,
        })
        .unwrap();
    let [first, second] =
        sources.map(|source| ExchangeStreamIdentity::try_new(source, task, node).unwrap());
    let input = Input { endpoint, first };
    let sibling = Input::new(task, NODE + 1);
    input.endpoint.register(backlog(first)).unwrap();
    input.endpoint.deliver(unit(first, 1, 0, 3)).unwrap();
    input.endpoint.register(end(second, 1, 0)).unwrap();
    let mut pin = input.endpoint.consumer().unwrap();
    let before = pin.observable().generation();
    pin.end_merge_demand().unwrap();
    assert!(pin.observable().generation() > before);
    assert!(input.endpoint.is_normally_closed());
    assert_eq!(input.endpoint.snapshot().queued_units, 0);
    assert!(input.endpoint.consumer().is_err());
    let last = input.endpoint.register(backlog(first)).unwrap().facts;
    assert_eq!(last.credit_end_offset, 8);
    assert_eq!(last.custody_through, 1);
    assert_eq!(
        last.receiver_closed,
        Some(ExchangeUnitCloseDisposition::Withdrawn)
    );
    assert_eq!(
        input
            .endpoint
            .register(end(second, 1, 0))
            .unwrap()
            .facts
            .receiver_closed,
        Some(ExchangeUnitCloseDisposition::Withdrawn)
    );
    for answer in input.answers() {
        assert_eq!(answer.unwrap(), last);
    }
    sibling.assert_receiving();
    input.endpoint.shut(EndpointClose::Normal);
    assert!(!pin.release_retired());
    assert!(!pin.release_retired());
    assert!(pin.release_retired());
    for answer in input.answers() {
        assert_eq!(answer.unwrap(), last);
    }
}
