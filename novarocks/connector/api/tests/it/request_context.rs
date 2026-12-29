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
use novarocks_connector_api::connector::{
    ConnectorIoBytes, ConnectorOperationControl, ConnectorRequestContext, ExternalMutationEvidence,
};
use novarocks_connector_types::{
    CatalogConnectorBinding, CatalogName, ConnectorErrorKind, ConnectorMutationOperationId,
    ConnectorName, LocalConnectorBindingEpoch, MAX_EXTERNAL_MUTATION_EVIDENCE_BYTES,
};
use std::time::{Duration, Instant};

#[test]
fn request_context_preserves_the_operation_deadline_and_stop_signal() {
    let deadline = Instant::now() + Duration::from_secs(30);
    let stop = novarocks_resource_api::stop::StopSource::new();
    let context = ConnectorRequestContext::try_new(
        deadline,
        stop.view(),
        novarocks_connector_types::testkit::statement_operation_identity(),
    )
    .unwrap();
    assert_eq!(context.deadline(), deadline);
    context.check_active().unwrap();
    stop.request_stop();
    assert_eq!(
        context.check_active().unwrap_err().kind(),
        ConnectorErrorKind::Cancelled
    );
}

#[test]
fn changing_the_catalog_reader_does_not_transfer_publication_or_stop_ownership() {
    use novarocks_connector_types::{ConnectorIdentity, OperationIdentity};

    let deadline = Instant::now() + Duration::from_secs(30);
    let stop = novarocks_resource_api::stop::StopSource::new();
    let request = |user| {
        ConnectorRequestContext::try_new(deadline, stop.view(), OperationIdentity::Statement(user))
            .unwrap()
    };
    let alice = ConnectorIdentity::new("alice", vec!["readers".into()]).unwrap();
    let bob = ConnectorIdentity::new("bob", vec!["owners".into()]).unwrap();
    let original = request(alice.clone()).with_statement_publication(None);
    let as_bob = original.clone().with_definer(bob.clone());
    assert_eq!(as_bob.access_identity(), Some(&bob));
    assert_eq!(as_bob.identity(), original.identity());
    assert!(request(bob).with_publication_from(&as_bob).is_err());
    let child = request(alice).with_publication_from(&as_bob).unwrap();
    assert_eq!(child.access_identity(), as_bob.access_identity());
    assert!(matches!(child.open_publication(), Err(error)
        if error.kind() == ConnectorErrorKind::InvalidRequest));
    stop.request_stop();
    assert_eq!(
        as_bob.check_active().unwrap_err().kind(),
        ConnectorErrorKind::Cancelled
    );
}

#[test]
fn request_read_sources_do_not_contribute_to_task_physical_input() {
    let task = ConnectorIoBytes::default();
    let cache = ConnectorIoBytes::default();
    let external = ConnectorIoBytes::default();
    let stop = novarocks_resource_api::stop::StopSource::new();
    let context = ConnectorRequestContext::try_new(
        Instant::now() + Duration::from_secs(30),
        stop.view(),
        novarocks_connector_types::testkit::statement_operation_identity(),
    )
    .unwrap()
    .with_physical_read_bytes(task.child_with_read_sources(cache.clone(), external.clone()));
    let reader = context.physical_read_bytes().unwrap();
    let recorder = reader.recorder();
    recorder.record_external(128);
    assert_eq!(task.snapshot(), Some(0));
    assert_eq!(reader.snapshot(), Some(0));
    recorder.record(64);
    recorder.record_cache(16);
    assert_eq!(cache.snapshot(), Some(16));
    assert_eq!(external.snapshot(), Some(128));
    assert_eq!(reader.snapshot(), Some(64));
    assert_eq!(task.snapshot(), Some(64));

    let untracked = task.child().recorder();
    untracked.record_external(128);
    untracked.record_cache(16);
    untracked.record(32);
    assert_eq!(task.snapshot(), Some(96));
    assert_eq!(cache.snapshot(), Some(16));
    assert_eq!(external.snapshot(), Some(128));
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
