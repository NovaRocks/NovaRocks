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

use std::num::NonZeroUsize;

use novarocks_cluster_types::testkit::worker_process_id;
use novarocks_execution_types::QueryId;
use novarocks_proto::novarocks::GetMemoryInfoResponse;
use novarocks_rpc_codec::ProtocolErrorKind;
use novarocks_rpc_codec::memory_info::MemoryInfoRequest;
use novarocks_rpc_codec::rpc::{
    CoordinatorRpcLane, RpcBodyKind, RpcDirection, RpcEndpointDomain, RpcMethod, RpcTrafficClass,
};
use prost::Message;

#[test]
fn memory_reports_are_unary_and_bound_to_the_worker_control_process() {
    let method = RpcMethod::GetMemoryInfo;
    assert!(method.is_allowed_at(RpcEndpointDomain::WorkerControl));
    assert!(!method.is_allowed_at(RpcEndpointDomain::WorkerData));
    assert_eq!(
        method.contract().traffic,
        RpcTrafficClass::Coordinator(CoordinatorRpcLane::LifecycleControl)
    );
    assert_eq!(
        method.contract().direction,
        RpcDirection::CoordinatorToWorker
    );
    assert_eq!(method.contract().body, RpcBodyKind::Unary);
    let original = MemoryInfoRequest::new(worker_process_id(), NonZeroUsize::new(2048).unwrap());
    let other = worker_process_id();
    assert_eq!(
        MemoryInfoRequest::parse_for_worker(original.to_proto(), other, 2048)
            .unwrap_err()
            .kind(),
        &ProtocolErrorKind::Conflict
    );
    let other_report = MemoryInfoRequest::new(other, NonZeroUsize::new(2048).unwrap())
        .respond(0, 0, 0, [])
        .unwrap();
    assert_eq!(
        original.decode(other_report).unwrap_err().kind(),
        &ProtocolErrorKind::Conflict
    );
}

#[test]
fn complete_report_preserves_signed_balances_and_rejects_ambiguous_entries() {
    let process = worker_process_id();
    let request = MemoryInfoRequest::new(process, NonZeroUsize::new(2048).unwrap());
    let entries = [
        (QueryId::new(i64::MIN, 1), -500),
        (QueryId::new(7, -1), i64::MAX),
    ];
    let response = request.respond(u64::MAX, -31, -10, entries).unwrap();
    let encoded = response.encode_to_vec();
    let decoded = request
        .decode(GetMemoryInfoResponse::decode(encoded.as_slice()).unwrap())
        .unwrap();
    assert_eq!(decoded.capacity_bytes, u64::MAX);
    assert_eq!(decoded.accounted_bytes, -31);
    assert_eq!(decoded.residual_bytes, -10);
    assert_eq!(decoded.balances, entries.into_iter().collect());
    let mut duplicate = response.clone();
    duplicate.balances.push(duplicate.balances[0]);
    assert_eq!(
        request.decode(duplicate).unwrap_err().kind(),
        &ProtocolErrorKind::DuplicateField
    );
    let mut partial = response;
    partial.balances[1].accounted_bytes = None;
    assert_eq!(
        request.decode(partial).unwrap_err().kind(),
        &ProtocolErrorKind::MissingField
    );
}

#[test]
fn the_complete_encoding_must_fit_both_control_message_limits() {
    let process = worker_process_id();
    let request = |size| MemoryInfoRequest::new(process, NonZeroUsize::new(size).unwrap());
    let entries = || (1..=256).map(|i| (QueryId::new(i, -i), i));
    let full = request(65536).respond(0, 0, 0, entries()).unwrap();
    let actual = full.encode_to_vec().len();
    assert!(actual > 2048);
    for (caller, worker) in [(2048, actual), (actual, 2048)] {
        let negotiated =
            MemoryInfoRequest::parse_for_worker(request(caller).to_proto(), process, worker)
                .unwrap();
        assert_eq!(
            negotiated.respond(0, 0, 0, entries()).unwrap_err().detail(),
            format!("complete worker memory report requires {actual} bytes, allowed 2048 bytes")
        );
        assert!(negotiated.respond(0, 0, 0, []).is_ok());
    }
    assert_eq!(
        request(2048).decode(full.clone()).unwrap_err().kind(),
        &ProtocolErrorKind::Capacity
    );
    let exact =
        MemoryInfoRequest::parse_for_worker(request(actual).to_proto(), process, actual).unwrap();
    assert_eq!(exact.respond(0, 0, 0, entries()).unwrap(), full);
    assert_eq!(exact.decode(full.clone()).unwrap().balances.len(), 256);
    for (caller, worker) in [(actual, actual + 1), (actual + 1, actual)] {
        let negotiated =
            MemoryInfoRequest::parse_for_worker(request(caller).to_proto(), process, worker)
                .unwrap();
        assert_eq!(negotiated.respond(0, 0, 0, entries()).unwrap(), full);
        let negotiated = MemoryInfoRequest::parse_for_worker(
            request(caller - 1).to_proto(),
            process,
            worker - 1,
        )
        .unwrap();
        let error = negotiated.respond(0, 0, 0, entries()).unwrap_err();
        assert_eq!(error.kind(), &ProtocolErrorKind::Capacity);
        assert_eq!(
            error.detail(),
            format!(
                "complete worker memory report requires {actual} bytes, allowed {} bytes",
                actual - 1
            )
        );
    }
}
