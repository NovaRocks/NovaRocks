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

use bytes::Bytes;
use novarocks_connector_api::connector::{ConnectorRequestContext, ExternalMutationEvidence};
use novarocks_connector_types::{
    CatalogConnectorBinding, CatalogName, ConnectorErrorKind, ConnectorMutationOperationId,
    ConnectorName, LocalConnectorBindingEpoch, MAX_CONNECTOR_HANDLE_PAYLOAD_BYTES,
    MAX_EXTERNAL_MUTATION_EVIDENCE_BYTES,
};
use std::time::{Duration, Instant};

#[test]
fn request_context_rejects_an_unbounded_payload_budget() {
    let deadline = Instant::now() + Duration::from_secs(1);
    assert_eq!(
        ConnectorRequestContext::try_new(
            deadline,
            novarocks_resource_api::stop::StopSource::new().view(),
            0,
            MAX_CONNECTOR_HANDLE_PAYLOAD_BYTES,
            novarocks_connector_types::testkit::statement_operation_identity(),
        )
        .err()
        .expect("a zero handle budget would make admission ambiguous")
        .kind(),
        ConnectorErrorKind::InvalidRequest
    );
}

#[test]
fn request_context_allows_a_query_budget_for_multiple_handles() {
    let context = ConnectorRequestContext::try_new(
        Instant::now() + Duration::from_secs(1),
        novarocks_resource_api::stop::StopSource::new().view(),
        MAX_CONNECTOR_HANDLE_PAYLOAD_BYTES,
        MAX_CONNECTOR_HANDLE_PAYLOAD_BYTES * 2,
        novarocks_connector_types::testkit::statement_operation_identity(),
    )
    .expect("a query budget may cover more than one bounded handle");

    assert_eq!(
        context.max_total_payload_bytes(),
        MAX_CONNECTOR_HANDLE_PAYLOAD_BYTES * 2
    );
}

#[test]
fn external_mutation_evidence_is_bounded_and_redacted() {
    let descriptor = CatalogConnectorBinding {
        connector_name: ConnectorName::parse("iceberg").expect("connector name"),
        catalog_name: CatalogName::parse("lake.catalog").expect("catalog name"),
    };
    let evidence = ExternalMutationEvidence::try_new(
        1,
        descriptor,
        LocalConnectorBindingEpoch::from_bytes([7; 16]),
        ConnectorMutationOperationId::from_bytes([9; 16]),
        "create-table",
        Bytes::from_static(b"secret-provider-payload"),
    )
    .expect("bounded evidence");
    assert_eq!(evidence.digest(), evidence.digest());
    let debug = format!("{evidence:?}");
    assert!(debug.contains("connector_payload_len"));
    assert!(!debug.contains("secret-provider-payload"));

    assert_eq!(
        ExternalMutationEvidence::try_new(
            1,
            evidence.descriptor().clone(),
            evidence.incarnation(),
            evidence.operation_id(),
            evidence.operation_kind(),
            Bytes::from(vec![0; MAX_EXTERNAL_MUTATION_EVIDENCE_BYTES + 1]),
        )
        .expect_err("oversized evidence must fail")
        .kind(),
        ConnectorErrorKind::ResourceExhausted,
    );
}
