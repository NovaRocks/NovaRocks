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

//! The common production installer owns CREATE/UPDATE evidence. These local
//! correctness cases use isolated directories, explicit inputs and a joining
//! catalog runtime bridge. No local synchronous installation runs on a Tokio
//! worker, and every bridge has exited before the directory owner is dropped.
use super::*;
use crate::catalog::publication::CatalogEvidencePolicy;
use crate::hadoop_catalog::oss_test_fixture as oss;
use crate::rest_protocol::test_server::{Reply, Script, TestServer};
use novarocks_spi::connector::{ConnectorStopOwner, ExternalMutationEffect};
use sha2::{Digest, Sha256};
use std::future::Future;
use std::time::Instant;

struct InstallFixture {
    catalog: Arc<HadoopFileSystemCatalog>,
    installation: FrozenInstallation,
    binding: IcebergReadBinding,
    evidence: EvidenceContext,
}

fn with_install<R: Send + 'static, F: Future<Output = R> + Send + 'static>(
    test: impl FnOnce(InstallFixture) -> F,
) -> R {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let bridge = crate::resources::IcebergCatalogRuntime::new(runtime.handle().clone());
    let directory = tempfile::tempdir().unwrap();
    let catalog = {
        let _entered = runtime.enter();
        Arc::new(super::super::tests::test_catalog(
            directory.path().to_str().unwrap(),
        ))
    };
    let attempt = catalog
        .prepare_create_attempt(
            &NamespaceIdent::new("db".into()),
            super::super::tests::test_creation("t"),
            "installer-test-operation".into(),
        )
        .unwrap();
    let installation =
        FrozenInstallation::new(attempt.facts.metadata_location, &attempt.metadata).unwrap();
    let preparation = ConnectorRequestContext::try_new(
        Instant::now() + Duration::from_secs(10),
        ConnectorStopOwner::new().view(),
        65536,
        131072,
    )
    .unwrap();
    let evidence = CatalogEvidencePolicy::default()
        .begin_evidence(&preparation)
        .unwrap();
    let binding =
        phase_binding(&original_binding(&catalog, &preparation).unwrap(), evidence).unwrap();
    bridge
        .block_on(test(InstallFixture {
            catalog,
            installation,
            binding,
            evidence,
        }))
        .expect("joining catalog bridge must exit normally")
}

fn seed(fixture: &InstallFixture, bytes: &[u8]) {
    let target = std::path::Path::new(&fixture.installation.location);
    std::fs::create_dir_all(target.parent().unwrap()).unwrap();
    std::fs::write(target, bytes).unwrap();
}

fn foreign_bytes(fixture: &InstallFixture, different_uuid: bool) -> Vec<u8> {
    let mut metadata: serde_json::Value =
        serde_json::from_slice(&fixture.installation.bytes).unwrap();
    metadata["properties"]["test.install-owner"] = "another-request".into();
    if different_uuid {
        let foreign = uuid::Uuid::from_bytes([0x6c; 16]);
        assert_ne!(foreign, fixture.installation.uuid);
        metadata["table-uuid"] = foreign.to_string().into();
    }
    let bytes = serde_json::to_vec_pretty(&metadata).unwrap();
    let parsed: TableMetadata =
        serde_json::from_slice(&bytes).expect("independently prepared complete metadata");
    assert_eq!(parsed.uuid() != fixture.installation.uuid, different_uuid);
    assert_ne!(bytes.as_slice(), fixture.installation.bytes.as_ref());
    bytes
}

fn assert_applied(evidence: DispatchEvidence, fixture: &InstallFixture) {
    let DispatchEvidence::Applied { proof } = evidence else {
        panic!("the exact installation must be Applied")
    };
    assert_eq!(proof.effect, ExternalMutationEffect::Applied);
    assert_eq!(
        proof.table_uuid.as_deref(),
        Some(fixture.installation.uuid.to_string().as_str())
    );
    assert_eq!(
        proof.metadata_location.as_deref(),
        Some(fixture.installation.location.as_str())
    );
    let expected_digest = format!("{:x}", Sha256::digest(&fixture.installation.bytes));
    assert_eq!(
        proof.metadata_digest.as_deref(),
        Some(expected_digest.as_str())
    );
    assert_eq!(
        std::fs::read(&fixture.installation.location).unwrap(),
        fixture.installation.bytes
    );
}

#[test]
fn created_and_exact_already_existing_slots_are_applied_for_create_and_update() {
    for existing in [false, true] {
        for (kind, no_op) in [
            (ConnectorMutationFailureKind::AlreadyExists, false),
            (ConnectorMutationFailureKind::AlreadyExists, true),
            (ConnectorMutationFailureKind::Conflict, false),
        ] {
            with_install(move |fixture| async move {
                if existing {
                    seed(&fixture, &fixture.installation.bytes);
                }
                let outcome = fixture
                    .installation
                    .install(
                        &fixture.catalog,
                        &fixture.binding,
                        fixture.evidence,
                        kind,
                        no_op,
                    )
                    .await;
                assert_applied(outcome, &fixture);
            });
        }
    }
}

#[test]
fn complete_foreign_slots_keep_create_policy_and_update_conflict_without_replacement() {
    for different_uuid in [false, true] {
        for (kind, no_op) in [
            (ConnectorMutationFailureKind::AlreadyExists, false),
            (ConnectorMutationFailureKind::AlreadyExists, true),
            (ConnectorMutationFailureKind::Conflict, false),
        ] {
            with_install(move |fixture| async move {
                let foreign = foreign_bytes(&fixture, different_uuid);
                seed(&fixture, &foreign);
                let outcome = fixture
                    .installation
                    .install(
                        &fixture.catalog,
                        &fixture.binding,
                        fixture.evidence,
                        kind,
                        no_op,
                    )
                    .await;
                if no_op {
                    let DispatchEvidence::Applied { proof } = outcome else {
                        panic!("conditional CREATE must be NoOp")
                    };
                    assert_eq!(proof.effect, ExternalMutationEffect::NoOp);
                    assert!(
                        proof.table_uuid.is_none(),
                        "NoOp cannot borrow the attempted CREATE identity"
                    );
                    assert!(proof.metadata_location.is_none());
                    assert!(proof.metadata_digest.is_none());
                } else {
                    let DispatchEvidence::Rejected { failure, .. } = outcome else {
                        panic!("a complete occupied slot must be rejected")
                    };
                    assert_eq!(failure.kind(), kind);
                }
                assert_eq!(
                    std::fs::read(&fixture.installation.location).unwrap(),
                    foreign
                );
            });
        }
    }
}

#[test]
fn already_exists_with_invalid_or_failed_readback_remains_unknown_even_for_noop_create() {
    for invalid in [false, true] {
        for (kind, no_op) in [
            (ConnectorMutationFailureKind::AlreadyExists, false),
            (ConnectorMutationFailureKind::AlreadyExists, true),
            (ConnectorMutationFailureKind::Conflict, false),
        ] {
            with_install(move |fixture| async move {
                if invalid {
                    seed(&fixture, b"not-json");
                } else {
                    seed(&fixture, &fixture.installation.bytes);
                    fixture
                        .catalog
                        .inject_test_fault(HadoopCatalogTestFault::AuthoritativeV1Read);
                }
                let outcome = fixture
                    .installation
                    .install(
                        &fixture.catalog,
                        &fixture.binding,
                        fixture.evidence,
                        kind,
                        no_op,
                    )
                    .await;
                assert!(
                    matches!(outcome, DispatchEvidence::Unknown { .. }),
                    "an unreadable occupied slot proves neither this install nor another complete request"
                );
                let observed = std::fs::read(&fixture.installation.location).unwrap();
                if invalid {
                    assert_eq!(observed, b"not-json");
                } else {
                    assert_eq!(observed, fixture.installation.bytes);
                }
            });
        }
    }
}

#[test]
fn ambiguous_install_errors_only_accept_exact_positive_readback_for_create_and_update() {
    for kind in [
        ConnectorMutationFailureKind::AlreadyExists,
        ConnectorMutationFailureKind::Conflict,
    ] {
        for existing in [false, true] {
            with_install(move |fixture| async move {
                if existing {
                    seed(&fixture, &fixture.installation.bytes);
                }
                fixture.catalog.inject_test_fault(if existing {
                    HadoopCatalogTestFault::AfterExistingConditionalResponseLoss
                } else {
                    HadoopCatalogTestFault::AfterConditionalResponseLoss
                });
                let outcome = fixture
                    .installation
                    .install(
                        &fixture.catalog,
                        &fixture.binding,
                        fixture.evidence,
                        kind,
                        false,
                    )
                    .await;
                assert_applied(outcome, &fixture);
            });
        }
        for invalid in [false, true] {
            with_install(move |fixture| async move {
                let original = if invalid {
                    b"not-json".to_vec()
                } else {
                    foreign_bytes(&fixture, true)
                };
                seed(&fixture, &original);
                fixture.catalog.inject_test_fault(
                    HadoopCatalogTestFault::AfterExistingConditionalResponseLoss,
                );
                let outcome = fixture
                    .installation
                    .install(
                        &fixture.catalog,
                        &fixture.binding,
                        fixture.evidence,
                        kind,
                        kind == ConnectorMutationFailureKind::AlreadyExists,
                    )
                    .await;
                let DispatchEvidence::Unknown { failure, .. } = outcome else {
                    panic!(
                        "foreign/invalid readback cannot reject or NoOp an ambiguous installation"
                    )
                };
                assert!(
                    failure
                        .message()
                        .contains("injected conditional existing response loss"),
                    "retain the install error when readback is invalid or foreign"
                );
                assert_eq!(
                    std::fs::read(&fixture.installation.location).unwrap(),
                    original
                );
            });
        }
    }
}

#[test]
fn ambiguous_install_and_readback_failures_preserve_original_unsupported_reason() {
    use novarocks_failure_types::FailureProjection;
    use novarocks_spi::connector::ConnectorErrorKind;
    with_install(|fixture| async move {
        fixture
            .catalog
            .inject_test_fault(HadoopCatalogTestFault::AfterConditionalUnsupported);
        fixture
            .catalog
            .inject_test_fault(HadoopCatalogTestFault::AuthoritativeV1Read);
        let outcome = fixture
            .installation
            .install(
                &fixture.catalog,
                &fixture.binding,
                fixture.evidence,
                ConnectorMutationFailureKind::AlreadyExists,
                false,
            )
            .await;
        let DispatchEvidence::Unknown { failure, .. } = outcome else {
            panic!("an unsupported response after install does not prove no effect")
        };
        assert_eq!(failure.kind(), ConnectorMutationFailureKind::Unsupported);
        let original = ConnectorError::new(
            ConnectorErrorKind::Unsupported,
            "independent expected storage classification",
        );
        assert_eq!(failure.failure_fact(), original.failure_fact());
        assert!(
            failure
                .message()
                .contains("injected unsupported response after conditional install")
        );
        assert!(failure.connector_source().is_some());
        assert_eq!(
            std::fs::read(&fixture.installation.location).unwrap(),
            fixture.installation.bytes
        );
    });
}

#[test]
fn failure_before_conditional_dispatch_keeps_target_absent() {
    with_install(|fixture| async move {
        fixture
            .catalog
            .inject_test_fault(HadoopCatalogTestFault::BeforeConditionalRequest);
        let outcome = fixture
            .installation
            .install(
                &fixture.catalog,
                &fixture.binding,
                fixture.evidence,
                ConnectorMutationFailureKind::AlreadyExists,
                false,
            )
            .await;
        let DispatchEvidence::NotDispatched { failure } = outcome else {
            panic!("failure before the conditional request must be NotDispatched")
        };
        assert!(
            failure
                .message()
                .contains("injected failure before Hadoop conditional install")
        );
        assert!(!std::path::Path::new(&fixture.installation.location).exists());
    });
}

#[test]
fn same_storage_failure_before_and_after_dispatch_keeps_fact_but_changes_evidence() {
    use novarocks_failure_types::FailureProjection;
    let expected = ConnectorError::from(FileError::new(FileErrorKind::Unsupported, "expected"));
    for after_dispatch in [false, true] {
        let expected = expected.failure_fact();
        with_install(move |fixture| async move {
            fixture.catalog.inject_test_fault(if after_dispatch {
                HadoopCatalogTestFault::AfterConditionalUnsupported
            } else {
                HadoopCatalogTestFault::BeforeConditionalUnsupported
            });
            if after_dispatch {
                fixture
                    .catalog
                    .inject_test_fault(HadoopCatalogTestFault::AuthoritativeV1Read);
            }
            let outcome = fixture
                .installation
                .install(
                    &fixture.catalog,
                    &fixture.binding,
                    fixture.evidence,
                    ConnectorMutationFailureKind::AlreadyExists,
                    false,
                )
                .await;
            let failure = match outcome {
                DispatchEvidence::Unknown { failure, .. } if after_dispatch => failure,
                DispatchEvidence::NotDispatched { failure } if !after_dispatch => failure,
                other => panic!("unexpected phase evidence: {other:?}"),
            };
            assert_eq!(failure.failure_fact(), expected);
            assert_eq!(
                std::path::Path::new(&fixture.installation.location).exists(),
                after_dispatch
            );
        });
    }
}

#[test]
fn conditional_rejection_with_missing_readback_is_unknown() {
    with_install(|fixture| async move {
        seed(&fixture, &foreign_bytes(&fixture, true));
        fixture
            .catalog
            .inject_test_fault(HadoopCatalogTestFault::BeforeConditionalReadDelete);
        let outcome = fixture
            .installation
            .install(
                &fixture.catalog,
                &fixture.binding,
                fixture.evidence,
                ConnectorMutationFailureKind::AlreadyExists,
                true,
            )
            .await;
        assert!(matches!(outcome, DispatchEvidence::Unknown { .. }));
        assert!(
            !fixture
                .catalog
                .take_test_fault(HadoopCatalogTestFault::BeforeConditionalReadDelete)
        );
        assert!(!std::path::Path::new(&fixture.installation.location).exists());
    });
}

#[test]
fn conditional_rejection_cannot_invent_negative_evidence_after_readback_deadline() {
    with_install(|mut fixture| async move {
        seed(&fixture, &foreign_bytes(&fixture, true));
        let preparation = fixture.binding.request_context().unwrap().clone();
        fixture.evidence = CatalogEvidencePolicy {
            // Permit ordinary operator setup; the exact post-install fault
            // expires this grant only after AlreadyExists has been observed.
            evidence: Duration::from_secs(5),
            ..Default::default()
        }
        .begin_evidence(&preparation)
        .unwrap();
        fixture.binding = phase_binding(&fixture.binding, fixture.evidence).unwrap();
        fixture
            .catalog
            .inject_test_fault(HadoopCatalogTestFault::BeforeConditionalReadEvidenceExpiry);
        let outcome = fixture
            .installation
            .install(
                &fixture.catalog,
                &fixture.binding,
                fixture.evidence,
                ConnectorMutationFailureKind::AlreadyExists,
                true,
            )
            .await;
        assert!(
            !fixture
                .catalog
                .take_test_fault(HadoopCatalogTestFault::BeforeConditionalReadEvidenceExpiry),
            "the exact post-install readback fault must be reached: {outcome:?}"
        );
        assert!(
            matches!(&outcome, DispatchEvidence::Unknown { failure, .. } if failure.kind() == ConnectorMutationFailureKind::DeadlineExceeded),
            "expired readback cannot establish NoOp or a definite rejection: {outcome:?}"
        );
    });
}

#[test]
fn oss_create_preparation_requires_declared_conditional_install() {
    super::super::tests::on_bridge(async {
        for declared in [None, Some(false), Some(true)] {
            let server =
                TestServer::start(Script::new().on("GET", oss::LIST_PATH, oss::empty_listing()));
            let (catalog, _) = oss::catalog(&server.url(), declared);
            let attempt = oss::create_request(&catalog, "t");
            let prepared = catalog
                .prepare_conditional_create(attempt, false, &oss::context())
                .await;
            if declared == Some(true) {
                assert!(matches!(
                    prepared.unwrap(),
                    PreparedPublication::Mutation { .. }
                ));
            } else {
                let failure = prepared.unwrap_err().0;
                assert_eq!(failure.kind(), ConnectorMutationFailureKind::Unsupported);
                assert!(
                    failure
                        .message()
                        .contains("s3.oss.conditional-create.enabled=true")
                );
            }
            oss::assert_object_reads(&server.requests());
        }
    });
}

#[test]
fn oss_create_replays_one_frozen_slot_after_a_lost_response() {
    use std::sync::Mutex;

    super::super::tests::on_bridge(async {
        let stored: Arc<Mutex<Option<Vec<u8>>>> = Arc::default();
        let (on_put, on_read) = (Arc::clone(&stored), Arc::clone(&stored));
        let server = TestServer::start(
            Script::new()
                .on("GET", oss::LIST_PATH, oss::empty_listing())
                .on("PUT", oss::METADATA_DIR, Reply::status(200))
                .on("PUT", oss::HINT, Reply::status(200))
                .on_fn("PUT", oss::FIRST_SLOT, move |request, index| {
                    if index == 0 {
                        *on_put.lock().unwrap() = Some(request.body.clone());
                        Reply::CloseAfterRequest
                    } else {
                        oss::error_reply(409, "FileAlreadyExists")
                    }
                })
                .on_fn("GET", oss::FIRST_SLOT, move |_, _| {
                    Reply::bytes(
                        200,
                        on_read.lock().unwrap().clone().expect("slot was installed"),
                    )
                }),
        );
        let (catalog, _) = oss::catalog(&server.url(), Some(true));
        let attempt = oss::create_request(&catalog, "t");
        let expected = attempt.facts().clone();
        let bytes = attempt.metadata_bytes().to_vec();
        let request = oss::context();
        let prepared = catalog
            .prepare_conditional_create(attempt, false, &request)
            .await
            .unwrap();
        oss::assert_object_reads(&server.requests());
        let PreparedPublication::Mutation { dispatch, .. } = prepared else {
            panic!("the empty canonical slot must prepare a create");
        };
        let context = CatalogEvidencePolicy::default()
            .begin_evidence(&request)
            .unwrap();
        let completion = dispatch.dispatch_once(context).await;
        let DispatchEvidence::Applied { proof } = completion.evidence else {
            panic!("exact readback must settle the response lost at the first PUT");
        };
        assert_eq!(proof.effect, ExternalMutationEffect::Applied);
        assert_eq!(
            proof.table_uuid.as_deref(),
            Some(expected.table_uuid.as_str())
        );
        assert_eq!(
            proof.metadata_location.as_deref(),
            Some(expected.metadata_location.as_str())
        );
        assert_eq!(
            proof.metadata_digest.as_deref(),
            Some(expected.metadata_digest.as_str())
        );
        let puts = server.requests_to("PUT", oss::FIRST_SLOT);
        assert!(puts.len() >= 2, "the SDK must replay the lost PUT");
        assert!(
            puts.iter().all(
                |put| put.header("x-oss-forbid-overwrite") == Some("true") && put.body == bytes
            )
        );
        assert_eq!(*stored.lock().unwrap(), Some(bytes));
        assert!(server.count("GET", oss::FIRST_SLOT) > 0);
        let finalization = completion
            .finalization
            .expect("the applied create owns its hint");
        assert_eq!(
            finalization
                .run(
                    CatalogEvidencePolicy::default()
                        .begin_finalization()
                        .unwrap()
                )
                .await,
            ExternalMutationFinalization::Complete,
        );
        let hint_writes = server.requests_to("PUT", oss::HINT);
        assert_eq!(hint_writes.len(), 1);
        assert_eq!(hint_writes[0].body, b"1\n");
        let requests = server.requests();
        oss::assert_put_targets(&requests, &[oss::METADATA_DIR, oss::FIRST_SLOT, oss::HINT]);
        let last_put = requests
            .iter()
            .rposition(|request| request.method == "PUT" && request.path() == oss::FIRST_SLOT)
            .unwrap();
        let first_read = requests
            .iter()
            .position(|request| request.method == "GET" && request.path() == oss::FIRST_SLOT)
            .unwrap();
        assert!(
            last_put < first_read,
            "readback must follow the last replay of the frozen slot"
        );
    });
}

#[test]
fn oss_create_requires_known_occupation_before_applying_create_policy() {
    super::super::tests::on_bridge(async {
        for (code, unreadable, conditional) in [
            ("FileAlreadyExists", false, false),
            ("FileAlreadyExists", false, true),
            ("FileAlreadyExists", true, true),
            ("FileImmutable", false, true),
            ("FileImmutable", true, true),
            ("OtherConflict", true, true),
        ] {
            let occupant: Arc<std::sync::OnceLock<Vec<u8>>> = Arc::default();
            let slot = Arc::clone(&occupant);
            let server = TestServer::start(
                Script::new()
                    .on("GET", oss::LIST_PATH, oss::empty_listing())
                    .on("PUT", oss::METADATA_DIR, Reply::status(200))
                    .on("PUT", oss::FIRST_SLOT, oss::error_reply(409, code))
                    .on_fn("GET", oss::FIRST_SLOT, move |_, _| {
                        if unreadable {
                            oss::error_reply(403, "AccessDenied")
                        } else {
                            Reply::bytes(
                                200,
                                slot.get()
                                    .expect("fixture prepares an exact occupant")
                                    .clone(),
                            )
                        }
                    }),
            );
            let (catalog, _) = oss::catalog(&server.url(), Some(true));
            let attempt = oss::create_request(&catalog, "t");
            let mut foreign: serde_json::Value =
                serde_json::from_slice(attempt.metadata_bytes()).unwrap();
            foreign["table-uuid"] = uuid::Uuid::from_bytes([0x71; 16]).to_string().into();
            let foreign = serde_json::to_vec(&foreign).unwrap();
            assert_ne!(
                serde_json::from_slice::<TableMetadata>(&foreign)
                    .unwrap()
                    .uuid(),
                attempt.metadata.uuid()
            );
            occupant.set(foreign).unwrap();
            let request = oss::context();
            let prepared = catalog
                .prepare_conditional_create(attempt, conditional, &request)
                .await
                .unwrap();
            let PreparedPublication::Mutation { dispatch, .. } = prepared else {
                panic!("the competitor becomes visible only after the slot is dispatched");
            };
            oss::assert_object_reads(&server.requests());
            let context = CatalogEvidencePolicy::default()
                .begin_evidence(&request)
                .unwrap();
            let completion = dispatch.dispatch_once(context).await;
            match completion.evidence {
                DispatchEvidence::Rejected { failure, .. }
                    if code == "FileAlreadyExists" && !unreadable && !conditional =>
                {
                    assert_eq!(failure.kind(), ConnectorMutationFailureKind::AlreadyExists);
                }
                DispatchEvidence::Applied { proof }
                    if code == "FileAlreadyExists" && !unreadable && conditional =>
                {
                    assert_eq!(proof.effect, ExternalMutationEffect::NoOp);
                    assert!(proof.table_uuid.is_none());
                    assert!(proof.metadata_location.is_none());
                    assert!(proof.metadata_digest.is_none());
                }
                DispatchEvidence::Unknown { failure, .. } if code != "FileAlreadyExists" => {
                    assert_eq!(failure.kind(), ConnectorMutationFailureKind::Unavailable);
                    assert!(
                        failure.message().contains(code),
                        "preserve the install error: {failure:?}"
                    );
                }
                DispatchEvidence::Unknown {
                    failure,
                    observation,
                } if unreadable => {
                    assert_eq!(
                        failure.kind(),
                        ConnectorMutationFailureKind::PermissionDenied
                    );
                    assert_eq!(observation.stage, "conditional-install-readback");
                }
                other => panic!("wrong OSS publication verdict for {code}: {other:?}"),
            }
            assert!(completion.finalization.is_none());
            assert_eq!(server.count("PUT", oss::FIRST_SLOT), 1);
            assert!(server.count("GET", oss::FIRST_SLOT) > 0);
            oss::assert_put_targets(&server.requests(), &[oss::METADATA_DIR, oss::FIRST_SLOT]);
        }
    });
}
