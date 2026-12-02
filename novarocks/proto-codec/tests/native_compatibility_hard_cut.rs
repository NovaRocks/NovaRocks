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

//! Frozen native membership carriers around compatibility changes.
//!
//! The pre-LNP-9 descriptor lacks field 5. The pre-catalog-manifest announce
//! and heartbeat have the common descriptor facts and no field 9.

use novarocks_proto_codec::ProtocolErrorKind;
use novarocks_proto_codec::membership::{
    BackendAnnounceRequest, BackendProcessDescriptor, BackendReportedState,
};
use novarocks_proto_models::novarocks;
use novarocks_types::NativeCompatibilityId;
use prost::Message;

// BackendProcessDescriptor{process_id, endpoint, deployment_id, build_identity}.
const PRE_LNP9_DESCRIPTOR: &[u8] = &[
    0x0a, 0x12, 0x0a, 0x10, 0x01, 0x9c, 0x98, 0xa9, 0x33, 0x90, 0x75, 0x76, 0x97, 0x7b, 0x33, 0xd1,
    0x88, 0xad, 0x1f, 0x06, 0x12, 0x05, 0x0a, 0x01, 0x62, 0x10, 0x01, 0x1a, 0x01, 0x64, 0x22, 0x01,
    0x76,
];

// Captured with the generated encoder at 0f0e637daee89c3cdf7458386509ba001e54c852.
// These carriers share one fixture process and all pre-manifest descriptor facts.
const PRE_MANIFEST_ANNOUNCE: &[u8] = &[
    0x0a, 0x78, 0x0a, 0x12, 0x0a, 0x10, 0x01, 0x9c, 0x98, 0xa9, 0x33, 0x90, 0x75, 0x76, 0x97, 0x7b,
    0x33, 0xd1, 0x88, 0xad, 0x1f, 0x06, 0x12, 0x0b, 0x0a, 0x06, 0x62, 0x65, 0x2e, 0x6f, 0x6c, 0x64,
    0x10, 0x8c, 0x47, 0x1a, 0x0b, 0x77, 0x61, 0x72, 0x65, 0x68, 0x6f, 0x75, 0x73, 0x65, 0x2d, 0x61,
    0x22, 0x14, 0x70, 0x72, 0x65, 0x2d, 0x6d, 0x61, 0x6e, 0x69, 0x66, 0x65, 0x73, 0x74, 0x2d, 0x66,
    0x69, 0x78, 0x74, 0x75, 0x72, 0x65, 0x2a, 0x22, 0x0a, 0x20, 0x42, 0x42, 0x42, 0x42, 0x42, 0x42,
    0x42, 0x42, 0x42, 0x42, 0x42, 0x42, 0x42, 0x42, 0x42, 0x42, 0x42, 0x42, 0x42, 0x42, 0x42, 0x42,
    0x42, 0x42, 0x42, 0x42, 0x42, 0x42, 0x42, 0x42, 0x42, 0x42, 0x30, 0x80, 0x20, 0x42, 0x0b, 0x0a,
    0x06, 0x62, 0x65, 0x2e, 0x6f, 0x6c, 0x64, 0x10, 0x8d, 0x47, 0x10, 0x01,
];
const PRE_MANIFEST_HEARTBEAT: &[u8] = &[
    0x18, 0x02, 0x2a, 0x78, 0x0a, 0x12, 0x0a, 0x10, 0x01, 0x9c, 0x98, 0xa9, 0x33, 0x90, 0x75, 0x76,
    0x97, 0x7b, 0x33, 0xd1, 0x88, 0xad, 0x1f, 0x06, 0x12, 0x0b, 0x0a, 0x06, 0x62, 0x65, 0x2e, 0x6f,
    0x6c, 0x64, 0x10, 0x8c, 0x47, 0x1a, 0x0b, 0x77, 0x61, 0x72, 0x65, 0x68, 0x6f, 0x75, 0x73, 0x65,
    0x2d, 0x61, 0x22, 0x14, 0x70, 0x72, 0x65, 0x2d, 0x6d, 0x61, 0x6e, 0x69, 0x66, 0x65, 0x73, 0x74,
    0x2d, 0x66, 0x69, 0x78, 0x74, 0x75, 0x72, 0x65, 0x2a, 0x22, 0x0a, 0x20, 0x42, 0x42, 0x42, 0x42,
    0x42, 0x42, 0x42, 0x42, 0x42, 0x42, 0x42, 0x42, 0x42, 0x42, 0x42, 0x42, 0x42, 0x42, 0x42, 0x42,
    0x42, 0x42, 0x42, 0x42, 0x42, 0x42, 0x42, 0x42, 0x42, 0x42, 0x42, 0x42, 0x30, 0x80, 0x20, 0x42,
    0x0b, 0x0a, 0x06, 0x62, 0x65, 0x2e, 0x6f, 0x6c, 0x64, 0x10, 0x8d, 0x47, 0x30, 0x01, 0x3a, 0x12,
    0x0a, 0x10, 0x61, 0x61, 0x61, 0x61, 0x61, 0x61, 0x61, 0x61, 0x61, 0x61, 0x61, 0x61, 0x61, 0x61,
    0x61, 0x61,
];

#[test]
fn pre_lnp9_descriptor_bytes_are_a_hard_cut() {
    let raw = novarocks::BackendProcessDescriptor::decode(PRE_LNP9_DESCRIPTOR)
        .expect("frozen pre-LNP-9 descriptor decodes");
    let error = BackendProcessDescriptor::parse(raw).expect_err("old descriptor must reject");
    assert_eq!(error.kind(), &ProtocolErrorKind::MissingField);
    assert_eq!(
        error.path().to_string(),
        "backend_process_descriptor.native_compatibility_id"
    );
}

#[test]
fn a_pre_manifest_announce_and_exact_heartbeat_describe_another_island() {
    let announce = novarocks::AnnounceBackendRequest::decode(PRE_MANIFEST_ANNOUNCE).unwrap();
    let heartbeat = novarocks::HeartbeatResponse::decode(PRE_MANIFEST_HEARTBEAT).unwrap();
    let old_island = NativeCompatibilityId::new([0x42; 32]);
    let local_island = NativeCompatibilityId::new([0x73; 32]);
    let old_announce =
        BackendAnnounceRequest::parse_for_island(announce.clone(), local_island).unwrap();
    let announced = old_announce.descriptor().unwrap().to_contract().unwrap();
    let reported = BackendProcessDescriptor::parse_for_island(
        heartbeat.descriptor.clone().unwrap(),
        local_island,
    )
    .unwrap()
    .to_contract()
    .unwrap();
    assert_eq!(
        old_announce.reported_state().unwrap(),
        BackendReportedState::Running
    );
    assert_eq!(announced, reported);
    assert_eq!(reported.native_compatibility_id(), old_island);
    assert_eq!(reported.control_endpoint().port(), 9101);
    assert_eq!(reported.catalog_manifest(), None);

    let missing_announce =
        BackendAnnounceRequest::parse_for_island(announce, old_island).unwrap_err();
    let missing_heartbeat =
        BackendProcessDescriptor::parse_for_island(heartbeat.descriptor.unwrap(), old_island)
            .unwrap_err();
    for error in [missing_announce, missing_heartbeat] {
        assert_eq!(error.kind(), &ProtocolErrorKind::MissingField);
        assert_eq!(
            error.path().to_string(),
            "backend_process_descriptor.catalog_manifest"
        );
    }
}

#[test]
fn a_peer_without_any_compatibility_identity_cannot_be_observed_as_another_island() {
    let broken = novarocks::BackendProcessDescriptor::decode(PRE_LNP9_DESCRIPTOR).unwrap();
    let error =
        BackendProcessDescriptor::parse_for_island(broken, NativeCompatibilityId::new([0x73; 32]))
            .unwrap_err();
    assert_eq!(error.kind(), &ProtocolErrorKind::MissingField);
    assert_eq!(
        error.path().to_string(),
        "backend_process_descriptor.native_compatibility_id"
    );
}
