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
use novarocks_execution::runtime::task::io::UnavailableExchangeReceiverPort;
use novarocks_rpc_codec::FieldPath;
use novarocks_rpc_codec::exchange_unit_codec as codec;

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
fn plane(frame: &codec::DecodedExchangeUnitFrame) -> RpcExchangeDataPlane {
    RpcExchangeDataPlane::new(
        Arc::new(UnavailableExchangeReceiverPort),
        TaskInboundCapabilities::new(),
        frame.stream.destination().worker_process_id(),
    )
}
#[test]
fn the_composed_data_plane_admits_a_frame_only_the_task_substrate_holds() {
    let mut frame = request();
    let plane = plane(&frame);
    let stream = frame.stream;
    let descriptor = crate::exchange_transmitter::tests::unit_frame_descriptor(stream);
    plane
        .unit_capabilities
        .install(Arc::new(descriptor))
        .unwrap();
    let caller = stream.source().task().worker_process_id();
    let deliver = |frame| {
        let reply = plane
            .deliver_unit(codec::encode_delivery_request(frame), caller)
            .unwrap();
        let proto::novarocks::deliver_exchange_unit_response::Outcome::Refused(refusal) =
            reply.outcome.unwrap()
        else {
            panic!("unavailable or absent receiver must refuse")
        };
        refusal
    };
    let authorized = deliver(frame.clone());
    frame.stream = ExchangeStreamIdentity::try_new(
        stream.source(),
        stream.destination(),
        novarocks_execution_types::FragmentNodeId::new(stream.destination_node().get() + 1),
    )
    .unwrap();
    // Only the authorized route reaches the explicit unavailable receiver.
    assert_ne!(authorized, deliver(frame));
}

#[test]
fn an_unheld_exact_unit_route_is_refused_before_receiver_delivery() {
    let frame = request();
    let plane = plane(&frame);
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
#[test]
fn failed_installed_route_projects_only_correlated_stop_observations() {
    use novarocks_execution::runtime::task::io::exchange_unit::{
        EXCHANGE_ROUTE_FAILURE_STOP, ExchangeBacklog, ExchangeBatchRange, ExchangeUnitSequence,
    };
    let mut frame = request();
    let plane = plane(&frame);
    let stream = frame.stream;
    let descriptor = crate::exchange_transmitter::tests::unit_frame_descriptor(stream);
    plane
        .unit_capabilities
        .install(Arc::new(descriptor.clone()))
        .unwrap();
    plane.unit_capabilities.stop_failed_task(&descriptor);
    plane.unit_capabilities.remove(&descriptor);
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
        codec::DecodedExchangeDeliveryOutcome::Refused(fact) if fact == unit_route_failure(460)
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
        let other = ExchangeStreamIdentity::try_new(
            descriptor.topology().inbound()[0].sources()[0],
            stream.destination(),
            stream.destination_node(),
        )
        .unwrap();
        assert!(
            codec::decode_demand_response(&response, &[other], FieldPath::root("test")).is_err()
        );
    }
}
#[test]
fn malformed_unit_envelope_is_refused_before_worker_or_receiver_authorization() {
    let frame = request();
    let plane = plane(&frame);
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
        plane(&frame)
            .deliver_unit(
                raw.clone(),
                novarocks_cluster_types::testkit::worker_process_id()
            )
            .unwrap_err()
            .code(),
        tonic::Code::PermissionDenied
    );
    let wrong = RpcExchangeDataPlane::new(
        Arc::new(UnavailableExchangeReceiverPort),
        TaskInboundCapabilities::new(),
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
