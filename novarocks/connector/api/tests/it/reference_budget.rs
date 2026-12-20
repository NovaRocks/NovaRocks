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

use novarocks_connector_api::connector::ConnectorRequestContext;
use novarocks_connector_types::{
    ConnectorErrorKind, ConnectorReadNamedReference, ConnectorReadReferenceFacts,
    ConnectorReadReferenceKind,
};
use novarocks_resource_api::stop::StopSource;
use std::sync::Arc;
use std::time::{Duration, Instant};

fn context(budget: usize, timeout: Duration) -> ConnectorRequestContext {
    ConnectorRequestContext::try_new(
        Instant::now() + timeout,
        StopSource::new().view(),
        budget,
        budget,
        novarocks_connector_types::testkit::statement_operation_identity(),
    )
    .expect("valid connector request context")
}

#[test]
fn spi5b_reference_facts_enforce_the_request_payload_budget() {
    let error = ConnectorReadReferenceFacts::try_new(
        vec![10],
        Vec::new(),
        vec![ConnectorReadNamedReference {
            name: Arc::from("main"),
            kind: ConnectorReadReferenceKind::Branch,
            snapshot_id: 10,
        }],
        None,
        context(16, Duration::from_secs(1)).max_total_payload_bytes(),
    )
    .expect_err("facts larger than the request budget must fail");

    assert_eq!(error.kind(), ConnectorErrorKind::ResourceExhausted);
}

#[test]
fn spi5b_reference_facts_enforce_the_request_total_payload_budget() {
    assert_eq!(
        ConnectorReadReferenceFacts::try_new(
            vec![1],
            vec![],
            vec![ConnectorReadNamedReference {
                name: Arc::from("reference-name-that-does-not-fit"),
                kind: ConnectorReadReferenceKind::Branch,
                snapshot_id: 1,
            }],
            Some(1),
            context(32, Duration::from_secs(30)).max_total_payload_bytes(),
        )
        .expect_err("facts must honor the request total payload budget")
        .kind(),
        ConnectorErrorKind::ResourceExhausted
    );
}
