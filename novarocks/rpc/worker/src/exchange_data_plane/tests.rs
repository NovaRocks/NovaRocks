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
use novarocks_execution::runtime::task::io::exchange_unit::ExchangeStreamObservation;
use novarocks_rpc_codec::FieldPath;
use novarocks_rpc_codec::exchange_unit_codec as codec;

/// The inputs that this process's node executions hold.
#[derive(Default)]
pub(crate) struct Inputs(pub(crate) Vec<Arc<ExchangeReceiveEndpoint>>);

impl ExchangeEndpoints for Inputs {
    fn find(
        &self,
        destination: novarocks_execution_types::TaskIdentity,
        node: novarocks_execution_types::FragmentNodeId,
    ) -> Option<Arc<ExchangeReceiveEndpoint>> {
        let mut held = self.0.iter();
        held.find(|input| input.key().task == destination && input.key().node_id == node.get())
            .cloned()
    }

    fn open_streams(
        &self,
        source: novarocks_cluster_types::WorkerProcessId,
        after: Option<ExchangeStreamIdentity>,
        limit: usize,
    ) -> Vec<ExchangeStreamObservation> {
        let mut page = Vec::new();
        for input in &self.0 {
            input.visit_open_streams(source, after, |observation| page.push(observation));
        }
        page.sort_unstable_by_key(|observation| observation.stream);
        page.truncate(limit);
        page
    }
}

fn request() -> codec::DecodedExchangeUnitFrame {
    let frame = crate::exchange_transmitter::tests::unit_frame().receiver;
    codec::DecodedExchangeUnitFrame {
        stream: frame.stream,
        sender_count: frame.sender_count,
        units: frame
            .units
            .into_iter()
            .map(|unit| codec::DecodedExchangeUnit {
                range: unit.range,
                payload: unit.payload,
            })
            .collect(),
        terminal_end: frame.terminal_end,
        backlog: frame.backlog,
    }
}
fn plane(frame: &codec::DecodedExchangeUnitFrame, inputs: Inputs) -> RpcExchangeDataPlane {
    RpcExchangeDataPlane::new(
        Arc::new(inputs),
        ExchangeEndpointFactory::default(),
        frame.stream.destination().worker_process_id(),
    )
}
/// The frame's own input, with the frame's sender and one more in its roster.
#[cfg(novarocks_dev_controls)]
fn input(stream: ExchangeStreamIdentity) -> (Arc<ExchangeReceiveEndpoint>, ExchangeStreamIdentity) {
    use novarocks_execution_types::{ExchangeSource, TaskId, TaskIdentity};
    let sender = stream.source().task();
    let other = TaskIdentity::new(
        sender.query_execution_id(),
        sender.stage_id(),
        TaskId::new(3).unwrap(),
        sender.worker_process_id(),
    );
    let (task, node) = (stream.destination(), stream.destination_node());
    let other = ExchangeSource::new(other, 0);
    let endpoint = novarocks_execution_testkit::exchange::endpoint_from(
        &ExchangeEndpointFactory::default(),
        task,
        node,
        vec![other, stream.source()],
        None,
    );
    let other = ExchangeStreamIdentity::try_new(other, task, node).unwrap();
    (endpoint, other)
}
#[cfg(novarocks_dev_controls)]
#[test]
fn the_composed_data_plane_admits_a_frame_only_the_task_substrate_holds() {
    let mut frame = request();
    let stream = frame.stream;
    let plane = plane(&frame, Inputs(vec![input(stream).0]));
    let deliver = |frame: codec::DecodedExchangeUnitFrame| {
        let (stream, range) = (frame.stream, frame.request_range());
        let caller = stream.source().task().worker_process_id();
        let request = codec::encode_delivery_request(frame);
        let reply = plane.deliver_unit(request, caller).unwrap();
        codec::decode_delivery_response(&reply, stream, range, FieldPath::root("test")).unwrap()
    };
    let not_held = codec::DecodedExchangeDeliveryOutcome::Refused(EXCHANGE_ROUTE_NOT_HELD);
    // The held input judges the frame itself: no grant preceded this Unit.
    assert_ne!(deliver(frame.clone()), not_held);
    frame.stream = ExchangeStreamIdentity::try_new(
        stream.source(),
        stream.destination(),
        novarocks_execution_types::FragmentNodeId::new(stream.destination_node().get() + 1),
    )
    .unwrap();
    assert_eq!(deliver(frame), not_held);
}
#[test]
fn an_unheld_exact_unit_route_is_refused_before_receiver_delivery() {
    let frame = request();
    let plane = plane(&frame, Inputs::default());
    let reply = plane
        .deliver_unit(
            codec::encode_delivery_request(frame.clone()),
            frame.stream.source().task().worker_process_id(),
        )
        .unwrap();
    let outcome = codec::decode_delivery_response(
        &reply,
        frame.stream,
        frame.request_range(),
        FieldPath::root("test"),
    )
    .unwrap();
    assert!(
        matches!(outcome,codec::DecodedExchangeDeliveryOutcome::Refused(fact) if fact.reason().code()==460)
    );
}
#[cfg(novarocks_dev_controls)]
#[test]
fn a_failure_stopped_input_projects_only_correlated_stop_observations() {
    use novarocks_execution::runtime::exchange::EndpointClose;
    use novarocks_execution::runtime::task::io::exchange_unit::{
        EXCHANGE_ROUTE_FAILURE_STOP, ExchangeBacklog, ExchangeBatchRange, ExchangeUnitSequence,
    };
    let mut frame = request();
    let stream = frame.stream;
    let (endpoint, other) = input(stream);
    endpoint.shut(EndpointClose::FailureStop);
    let plane = plane(&frame, Inputs(vec![endpoint]));
    let caller = stream.source().task().worker_process_id();
    let request = codec::encode_delivery_request(frame.clone());
    let response = plane.deliver_unit(request, caller).unwrap();
    assert!(matches!(
        codec::decode_delivery_response(&response, stream, frame.request_range(), FieldPath::root("test")).unwrap(),
        codec::DecodedExchangeDeliveryOutcome::Refused(fact) if fact == EXCHANGE_ROUTE_FAILURE_STOP
    ));
    assert!(
        codec::decode_delivery_response(
            &response,
            stream,
            ExchangeBatchRange {
                first: ExchangeUnitSequence::FIRST,
                last: ExchangeUnitSequence::FIRST
            },
            FieldPath::root("test"),
        )
        .is_err()
    );
    frame.sender_count += 1;
    let wrong_count = plane
        .deliver_unit(codec::encode_delivery_request(frame.clone()), caller)
        .unwrap();
    assert!(matches!(
        codec::decode_delivery_response(&wrong_count, stream, frame.request_range(), FieldPath::root("test")).unwrap(),
        codec::DecodedExchangeDeliveryOutcome::Refused(fact) if fact == EXCHANGE_ROUTE_NOT_HELD
    ));
    for operation in [
        codec::ExchangeDemandOperation::Backlog(ExchangeBacklog {
            next_sequence: ExchangeUnitSequence::FIRST,
            start_offset: 0,
            pending_wire_bytes: 1,
            head_wire_bytes: 1,
            following_wire_lengths: Vec::new(),
        }),
        codec::ExchangeDemandOperation::TerminalEnd(
            novarocks_execution_types::ordered_retained_stream::exchange::ExchangeEnd {
                sequence: ExchangeUnitSequence::FIRST,
                end_offset: 0,
            },
        ),
    ] {
        let request = codec::encode_demand_request(
            &[codec::DecodedExchangeDemandEntry { stream, operation }],
            FieldPath::root("test"),
        )
        .unwrap();
        let response = plane.register_unit_demands(request, caller).unwrap();
        let decoded =
            codec::decode_demand_response(&response, &[stream], FieldPath::root("test")).unwrap();
        assert_eq!(decoded.results[0].outcome, Err(EXCHANGE_ROUTE_FAILURE_STOP));
        assert!(
            codec::decode_demand_response(&response, &[other], FieldPath::root("test")).is_err()
        );
    }
}
#[test]
fn malformed_unit_envelope_is_refused_before_worker_or_receiver_authorization() {
    let frame = request();
    let plane = plane(&frame, Inputs::default());
    for mutation in 0..7 {
        let mut raw = codec::encode_delivery_request(frame.clone());
        match mutation {
            0 => raw.stream = None,
            1 => raw.stream.as_mut().unwrap().destination_task = None,
            2 => raw.stream.as_mut().unwrap().sender_ordinal += 1,
            3 => raw.sender_count = 0,
            4 => raw.sender_count = raw.stream.as_ref().unwrap().sender_ordinal,
            5 => raw.stream.as_mut().unwrap().destination_node_id = -1,
            _ => raw.units.clear(),
        }
        assert_eq!(
            plane
                .deliver_unit(raw, frame.stream.source().task().worker_process_id())
                .unwrap_err()
                .code(),
            tonic::Code::InvalidArgument
        );
    }
}
#[test]
fn authenticated_pair_cannot_substitute_another_backend_or_reused_destination() {
    let frame = request();
    let raw = codec::encode_delivery_request(frame.clone());
    assert_eq!(
        plane(&frame, Inputs::default())
            .deliver_unit(
                raw.clone(),
                novarocks_cluster_types::testkit::worker_process_id()
            )
            .unwrap_err()
            .code(),
        tonic::Code::PermissionDenied
    );
    let wrong = RpcExchangeDataPlane::new(
        Arc::new(Inputs::default()),
        ExchangeEndpointFactory::default(),
        novarocks_cluster_types::testkit::worker_process_id(),
    );
    assert_eq!(
        wrong
            .deliver_unit(raw, frame.stream.source().task().worker_process_id())
            .unwrap_err()
            .code(),
        tonic::Code::FailedPrecondition
    );
}
