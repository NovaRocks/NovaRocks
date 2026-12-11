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
use novarocks_execution_types::{CatalogManifestProgress, CatalogManifestReader};
use novarocks_connector_types::{CatalogHandle, CatalogVersion, ConnectorInstanceId};

fn manifest_of_length(length: usize) -> CatalogManifest {
    CatalogManifest::try_from_handles([CatalogHandle::new(
        ConnectorInstanceId::try_from_canonical(&"x".repeat(length - 40)).unwrap(),
        CatalogVersion::from_bytes([2; 32]),
    )])
    .unwrap()
}

fn request(
    process: DomainWorkerProcessId,
    manifest: &CatalogManifest,
    offset: u64,
    limit: usize,
) -> CatalogManifestPageRequest {
    CatalogManifestPageRequest::new(
        process,
        manifest.root(),
        offset,
        NonZeroUsize::new(limit).unwrap(),
    )
}

fn expected_response(
    request: CatalogManifestPageRequest,
    payload_bytes: usize,
    last: bool,
) -> wire::FetchCatalogManifestPageResponse {
    wire::FetchCatalogManifestPageResponse {
        process_id: request.to_proto().expected_process_id,
        root: request.root.as_bytes().to_vec(),
        offset: request.offset,
        entries: vec![0; payload_bytes],
        last,
    }
}

#[test]
fn the_grant_is_quoted_by_the_actual_message_at_offset_and_length_boundaries() {
    let process = novarocks_cluster_types::testkit::worker_process_id();
    for offset in [0, 1, 127, 128, 16_383, 16_384] {
        for length in [1, 126, 127, 128, 129, 16_383, 16_384] {
            let manifest = manifest_of_length((offset as usize + length + 2).max(41));
            let unbounded = request(process, &manifest, offset, usize::MAX);
            let exact_budget = expected_response(unbounded, length, false)
                .encode_to_vec()
                .len();
            let next_budget = expected_response(unbounded, length + 1, false)
                .encode_to_vec()
                .len();
            for budget in [exact_budget, next_budget - 1] {
                for (fe_bytes, be_bytes) in [(budget, budget + 10), (budget + 10, budget)] {
                    let request = request(process, &manifest, offset, fe_bytes);
                    let proto = request.to_proto();
                    let wire_request = wire::FetchCatalogManifestPageRequest::decode(
                        proto.encode_to_vec().as_slice(),
                    )
                    .unwrap();
                    assert_eq!(CatalogManifestPageRequest::parse(wire_request), Ok(request));
                    let raw = request
                        .respond(process, &manifest, be_bytes)
                        .unwrap()
                        .into_proto();
                    assert_eq!(raw.entries.len(), length);
                    assert!(!raw.last);
                    assert_eq!(raw.encoded_len(), exact_budget);
                    assert_eq!(raw.encode_to_vec().len(), exact_budget);
                    let response =
                        CatalogManifestPageResponse::parse_for_request(raw, request).unwrap();
                    let page = response.page();
                    assert_eq!(page.offset, offset);
                    assert_eq!(
                        page.bytes,
                        manifest.page(process, offset, length).unwrap().bytes
                    );
                }
            }
        }
    }
}

#[test]
fn terminal_flag_bytes_are_admitted_before_the_last_page_is_sent() {
    let process = novarocks_cluster_types::testkit::worker_process_id();
    let manifest = manifest_of_length(128);
    let complete = expected_response(request(process, &manifest, 0, 512), 128, true);
    let complete_budget = complete.encoded_len();
    let direct = request(process, &manifest, 0, complete_budget)
        .respond(process, &manifest, usize::MAX)
        .unwrap();
    assert!(direct.page().last);
    assert_eq!(direct.into_proto().encode_to_vec().len(), complete_budget);

    let first = request(process, &manifest, 0, complete_budget - 1)
        .respond(process, &manifest, usize::MAX)
        .unwrap();
    assert!(!first.page().last);
    assert_eq!(first.page().bytes.len(), 127);
    let CatalogManifestProgress::NeedPage(reader) =
        CatalogManifestReader::new(process, manifest.root())
            .accept_page(first.page())
            .unwrap()
    else {
        panic!("a truncated page did not advance the reader");
    };
    let second = request(
        process,
        &manifest,
        reader.next_offset(),
        complete_budget - 1,
    )
    .respond(process, &manifest, usize::MAX)
    .unwrap();
    assert!(second.page().last);
    assert_eq!(second.page().bytes.len(), 1);
    let CatalogManifestProgress::Verified(result) = reader.accept_page(second.page()).unwrap()
    else {
        panic!("the final page did not verify the complete manifest");
    };
    assert_eq!(result.handles().len(), 1);

    // One remaining byte must fit together with the terminal flag.
    let last = expected_response(request(process, &manifest, 127, 512), 1, true);
    let error = request(process, &manifest, 127, last.encoded_len() - 1)
        .respond(process, &manifest, usize::MAX)
        .unwrap_err();
    assert_eq!(error.kind(), &ProtocolErrorKind::Capacity);
}

#[test]
fn an_empty_manifest_still_costs_its_complete_terminal_envelope() {
    let process = novarocks_cluster_types::testkit::worker_process_id();
    let empty = CatalogManifest::try_from_handles([]).unwrap();
    let budget = expected_response(request(process, &empty, 0, 512), 0, true).encoded_len();
    let exactly = request(process, &empty, 0, budget);
    let raw = exactly
        .respond(process, &empty, budget)
        .unwrap()
        .into_proto();
    assert!(raw.entries.is_empty() && raw.last);
    assert_eq!(raw.encode_to_vec().len(), budget);
    let reply = CatalogManifestPageResponse::parse_for_request(raw, exactly).unwrap();
    assert!(
        matches!(CatalogManifestReader::new(process, empty.root()).accept_page(reply.page()),
            Ok(CatalogManifestProgress::Verified(verified)) if verified.handles().is_empty())
    );

    for (coordinator, backend) in [(budget - 1, budget), (budget, budget - 1)] {
        assert_eq!(
            request(process, &empty, 0, coordinator)
                .respond(process, &empty, backend)
                .unwrap_err()
                .kind(),
            &ProtocolErrorKind::Capacity
        );
    }
    assert_eq!(
        request(process, &empty, 0, budget)
            .respond(process, &empty, 0)
            .unwrap_err()
            .kind(),
        &ProtocolErrorKind::Capacity
    );
}

#[test]
fn a_request_can_only_read_the_named_process_and_root_at_a_real_offset() {
    let process = novarocks_cluster_types::testkit::worker_process_id();
    let manifest = manifest_of_length(41);
    let valid = request(process, &manifest, 0, 1024);
    let error = valid
        .respond(
            novarocks_cluster_types::testkit::worker_process_id(),
            &manifest,
            1024,
        )
        .unwrap_err();
    assert_eq!(error.kind(), &ProtocolErrorKind::Conflict);
    assert_eq!(
        error.path().to_string(),
        format!("{REQUEST}.expected_process_id")
    );

    let other = manifest_of_length(42);
    let error = valid.respond(process, &other, 1024).unwrap_err();
    assert_eq!(error.kind(), &ProtocolErrorKind::Conflict);
    assert_eq!(error.path().to_string(), format!("{REQUEST}.expected_root"));

    for offset in [41, 42, u64::MAX] {
        let error = request(process, &manifest, offset, 1024)
            .respond(process, &manifest, 1024)
            .unwrap_err();
        assert_eq!(error.kind(), &ProtocolErrorKind::OutOfRange);
        assert_eq!(error.path().to_string(), format!("{REQUEST}.offset"));
    }

    let mut raw = valid.to_proto();
    raw.maximum_response_bytes = 0;
    let error = CatalogManifestPageRequest::parse(raw).unwrap_err();
    assert_eq!(error.kind(), &ProtocolErrorKind::OutOfRange);
    assert_eq!(
        error.path().to_string(),
        format!("{REQUEST}.maximum_response_bytes")
    );

    let mut raw = valid.to_proto();
    raw.expected_root.pop();
    let error = CatalogManifestPageRequest::parse(raw).unwrap_err();
    assert_eq!(error.kind(), &ProtocolErrorKind::InvalidValue);
    assert_eq!(error.path().to_string(), format!("{REQUEST}.expected_root"));

    let mut raw = valid.to_proto();
    raw.expected_process_id = None;
    assert_eq!(
        CatalogManifestPageRequest::parse(raw).unwrap_err().kind(),
        &ProtocolErrorKind::MissingField
    );
    let mut raw = valid.to_proto();
    raw.expected_process_id.as_mut().unwrap().value.fill(0);
    assert_eq!(
        CatalogManifestPageRequest::parse(raw).unwrap_err().kind(),
        &ProtocolErrorKind::InvalidValue
    );
}

#[test]
fn the_coordinator_checks_the_reply_against_the_original_admitted_request() {
    let process = novarocks_cluster_types::testkit::worker_process_id();
    let manifest = manifest_of_length(41);
    let first = request(process, &manifest, 0, 1024);
    let raw = first
        .respond(process, &manifest, 1024)
        .unwrap()
        .into_proto();

    for (field, changed) in [
        (
            "process_id",
            wire::FetchCatalogManifestPageResponse {
                process_id: Some(
                    WorkerProcessId::from_domain(
                        novarocks_cluster_types::testkit::worker_process_id(),
                    )
                    .as_proto()
                    .clone(),
                ),
                ..raw.clone()
            },
        ),
        (
            "root",
            wire::FetchCatalogManifestPageResponse {
                root: vec![0; 32],
                ..raw.clone()
            },
        ),
        (
            "offset",
            wire::FetchCatalogManifestPageResponse {
                offset: 1,
                ..raw.clone()
            },
        ),
    ] {
        let error = CatalogManifestPageResponse::parse_for_request(changed, first).unwrap_err();
        assert_eq!(error.kind(), &ProtocolErrorKind::InconsistentFields);
        assert_eq!(error.path().to_string(), format!("{RESPONSE}.{field}"));
    }

    let tight = request(process, &manifest, 0, raw.encoded_len() - 1);
    assert_eq!(
        CatalogManifestPageResponse::parse_for_request(raw, tight)
            .unwrap_err()
            .kind(),
        &ProtocolErrorKind::Capacity
    );
    for (offset, last) in [(0, false), (1, false), (1, true)] {
        let request = request(process, &manifest, offset, 1024);
        let raw = expected_response(request, 0, last);
        assert_eq!(
            CatalogManifestPageResponse::parse_for_request(raw, request)
                .unwrap_err()
                .kind(),
            &ProtocolErrorKind::InvalidValue
        );
    }
    let overflow = request(process, &manifest, u64::MAX, 1024);
    assert_eq!(
        CatalogManifestPageResponse::parse_for_request(
            expected_response(overflow, 1, true),
            overflow,
        )
        .unwrap_err()
        .kind(),
        &ProtocolErrorKind::OutOfRange
    );
}
