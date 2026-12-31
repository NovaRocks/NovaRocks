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

use crate::iceberg::{TableRequirement, TableUpdate};
use crate::rest_protocol::wire::CommitTableRequest;
use crate::testkit::http::RecordedRequest;
use crate::testkit::rest_catalog::hold_request;
use novarocks_connector_api::connector::{
    ConnectorCatalogMutationOperation, ConnectorCatalogMutationSession, ConnectorRefAction,
};
use novarocks_connector_types::{
    ConnectorRefKind, ConnectorTableIdentity, CreateOrReplacePolicy, DropPolicy,
};

const EXPIRY_RACE_TABLE_PATH: &str = "/v1/namespaces/maintenance_test/tables/t";

#[test]
fn expiry_reprepares_when_a_real_drop_removes_an_observed_branch() {
    let (intercept, held) = hold_request(is_expiry_race_commit);
    let (executor, warehouse, base, key) =
        adapter_with_catalog(RestTestCatalog::with_interceptor(intercept));
    let (before, old_snapshot) = expiry_race_table(&executor, &base);
    let head = before.metadata().current_snapshot_id().unwrap();
    let refs = expiry_race_ref_session(&base);
    let create = expiry_race_create_ref(&refs, ConnectorRefKind::Branch, "dev", head);
    assert!(matches!(
        refs.execute_operation(
            novarocks_connector_types::testkit::connector_mutation_operation_id(),
            create,
            context(),
        )
        .unwrap(),
        ExternalMutationOutcome::KnownCommitted {
            effect: ExternalMutationEffect::Applied,
            ..
        }
    ));
    let initial_posts = warehouse.requests_to("POST", EXPIRY_RACE_TABLE_PATH).len();
    let lease = expiry_race_maintenance_session(&base);
    let plan = executor
        .block_on(lease.plan_maintenance(explicit_expiry_request(&key, false)))
        .unwrap();
    let execute =
        ConnectorMetadataMaintenanceExecuteRequest::try_new(plan.clone(), context()).unwrap();
    let drop_operation_id = novarocks_connector_types::testkit::connector_mutation_operation_id();
    let outcome = std::thread::scope(|scope| {
        let mut held = held;
        let expire = scope.spawn(|| executor.block_on(lease.execute(execute)).unwrap());
        executor.block_on(held.reached());
        let drop = ConnectorCatalogMutationOperation::AlterRef {
            table: expiry_race_table_identity(&refs),
            action: ConnectorRefAction::Drop {
                kind: ConnectorRefKind::Branch,
                name: "dev".into(),
                policy: DropPolicy::FailIfMissing,
            },
        };
        let removed = refs.execute_operation(drop_operation_id, drop, context());
        held.release();
        let expired = expire.join().unwrap();
        (removed.unwrap(), expired)
    });
    let (removed, expired) = outcome;
    assert!(matches!(
        removed,
        ExternalMutationOutcome::KnownCommitted {
            effect: ExternalMutationEffect::Applied,
            receipt,
            ..
        } if receipt.operation_id() == drop_operation_id
    ));
    let ExternalMutationOutcome::KnownCommitted {
        effect: ExternalMutationEffect::Applied,
        receipt,
        finalization: ExternalMutationFinalization::Complete,
        cleanup: ExternalMutationFinalization::Complete,
    } = expired
    else {
        panic!(
            "expiration must commit after removing the obsolete branch requirement: {expired:?}"
        );
    };
    assert_eq!(receipt.operation_id(), plan.operation_id());
    assert_eq!(receipt.intent_digest(), plan.intent_digest());
    assert_eq!(receipt.summary().affected_versions, 1);
    let evidence: IcebergMetadataMaintenanceReceiptV1 =
        serde_json::from_slice(receipt.connector_payload()).unwrap();
    assert_eq!(evidence.attempt_ordinal, 1);
    assert_eq!(evidence.base_snapshot_id, Some(head));
    assert_eq!(evidence.snapshot_id, Some(head));

    let posts = warehouse.requests_to("POST", EXPIRY_RACE_TABLE_PATH);
    let [first, drop, second] = &posts[initial_posts..] else {
        panic!("expected two expiration attempts and one competing DROP");
    };
    let responses = warehouse.responses_to("POST", EXPIRY_RACE_TABLE_PATH);
    let [(drop_wire, 200), (first_wire, 409), (second_wire, 200)] = &responses[initial_posts..]
    else {
        panic!("the REST handler must commit DROP, reject stale expire, then commit fresh expire");
    };
    assert_eq!(first.body, first_wire.body);
    assert_eq!(drop.body, drop_wire.body);
    assert_eq!(second.body, second_wire.body);
    let [first, drop, second] = [first, drop, second].map(expiry_race_request);
    let uuid = TableRequirement::UuidMatch {
        uuid: before.metadata().uuid(),
    };
    let main = ref_requirement("main", Some(head));
    let dev = ref_requirement("dev", Some(head));
    assert!(first.requirements.contains(&uuid));
    assert!(first.requirements.contains(&main));
    assert!(first.requirements.contains(&dev));
    assert!(drop.requirements.contains(&dev));
    assert_eq!(
        drop.updates,
        vec![TableUpdate::RemoveSnapshotRef {
            ref_name: "dev".into()
        }]
    );
    assert!(second.requirements.contains(&uuid));
    assert!(second.requirements.contains(&main));
    assert!(!second.requirements.iter().any(|requirement| matches!(
        requirement,
        TableRequirement::RefSnapshotIdMatch { r#ref, .. } if r#ref == "dev"
    )));
    assert!(first.updates.contains(&TableUpdate::RemoveSnapshots {
        snapshot_ids: vec![old_snapshot],
    }));
    assert_eq!(first.updates, second.updates);

    let after = read_expiry_race_table(&executor, &base, before.identifier());
    assert!(!after.metadata().refs().contains_key("dev"));
    assert!(after.metadata().snapshot_by_id(old_snapshot).is_none());
    assert_eq!(after.metadata().current_snapshot_id(), Some(head));
}

#[test]
fn applied_expiry_reclaims_after_the_publication_retry_budget_expires() {
    let (intercept, held) = hold_request(is_expiry_race_commit);
    let (executor, _warehouse, base, key) =
        adapter_with_catalog(RestTestCatalog::with_interceptor(intercept));
    let (table, old) = expiry_race_table(&executor, &base);
    let list = novarocks_fs::FsLocation::parse(
        table
            .metadata()
            .snapshot_by_id(old)
            .unwrap()
            .manifest_list(),
    )
    .unwrap();
    assert!(std::path::Path::new(list.path()).exists());
    let budget_ms = 1000;
    foreign_properties(
        base.runtime.resources().catalog_runtime().clone(),
        competing_adapter(&base),
        table.identifier().clone(),
        HashMap::from([(
            "commit.retry.total-timeout-ms".into(),
            budget_ms.to_string(),
        )]),
    );
    let lease = expiry_race_maintenance_session(&base);
    let plan = executor
        .block_on(lease.plan_maintenance(explicit_expiry_request(&key, false)))
        .unwrap();
    let execute = ConnectorMetadataMaintenanceExecuteRequest::try_new(plan, context()).unwrap();
    let expired = std::thread::scope(|scope| {
        let mut held = held;
        let expire = scope.spawn(|| executor.block_on(lease.execute(execute)).unwrap());
        executor.block_on(held.reached());
        // The catalog already owns this send. Exhaust the retry budget only
        // after seeing the actual expiration, before returning its receipt.
        std::thread::sleep(std::time::Duration::from_millis(budget_ms + 10));
        held.release();
        expire.join().unwrap()
    });
    let ExternalMutationOutcome::KnownCommitted {
        effect: ExternalMutationEffect::Applied,
        receipt,
        finalization: ExternalMutationFinalization::Complete,
        cleanup: ExternalMutationFinalization::Complete,
    } = expired
    else {
        panic!("reclamation lost the statement deadline: {expired:?}")
    };
    assert_eq!(receipt.summary().affected_versions, 1);
    assert_eq!(receipt.summary().cleanup_failed, 0);
    assert!(receipt.summary().cleanup_succeeded >= 1);
    assert!(!std::path::Path::new(list.path()).exists());
}

#[test]
fn expiry_audits_a_late_tag_and_protects_its_manifest_list() {
    let (intercept, held) = hold_request(is_expiry_race_commit);
    let (executor, warehouse, base, key) =
        adapter_with_catalog(RestTestCatalog::with_interceptor(intercept));
    let (before, old_snapshot) = expiry_race_table(&executor, &base);
    let manifest_list = before
        .metadata()
        .snapshot_by_id(old_snapshot)
        .unwrap()
        .manifest_list();
    let manifest_path = novarocks_fs::FsLocation::parse(manifest_list).unwrap();
    let content = std::fs::read(manifest_path.path()).unwrap();
    assert!(before.metadata().snapshots().all(|snapshot| {
        snapshot.snapshot_id() == old_snapshot || snapshot.manifest_list() != manifest_list
    }));
    let initial_posts = warehouse.requests_to("POST", EXPIRY_RACE_TABLE_PATH).len();
    let refs = expiry_race_ref_session(&base);
    let lease = expiry_race_maintenance_session(&base);
    let plan = executor
        .block_on(lease.plan_maintenance(explicit_expiry_request(&key, false)))
        .unwrap();
    let execute =
        ConnectorMetadataMaintenanceExecuteRequest::try_new(plan.clone(), context()).unwrap();
    let tag_operation_id = novarocks_connector_types::testkit::connector_mutation_operation_id();
    let ((created, predecessor), expired) = std::thread::scope(|scope| {
        // Keep release custody in this closure so unwinding also unblocks the
        // scoped worker before the scope joins it.
        let mut held = held;
        let expire = scope.spawn(|| executor.block_on(lease.execute(execute)).unwrap());
        executor.block_on(held.reached());
        let created = refs
            .execute_operation(
                tag_operation_id,
                expiry_race_create_ref(&refs, ConnectorRefKind::Tag, "late_tag", old_snapshot),
                context(),
            )
            .unwrap();
        let predecessor = read_expiry_race_table(&executor, &base, before.identifier());
        assert_eq!(
            predecessor.metadata().refs()["late_tag"].snapshot_id,
            old_snapshot
        );
        held.release();
        ((created, predecessor), expire.join().unwrap())
    });
    assert!(matches!(
        created,
        ExternalMutationOutcome::KnownCommitted {
            effect: ExternalMutationEffect::Applied,
            receipt,
            ..
        } if receipt.operation_id() == tag_operation_id
    ));
    let ExternalMutationOutcome::KnownCommitted {
        effect: ExternalMutationEffect::Applied,
        receipt,
        finalization: ExternalMutationFinalization::Complete,
        cleanup: ExternalMutationFinalization::Failed(cleanup),
    } = expired
    else {
        panic!("lost tag cleanup must be reported separately from confirmed expiry: {expired:?}");
    };
    assert_eq!(receipt.operation_id(), plan.operation_id());
    assert_eq!(receipt.summary().affected_versions, 1);
    let diagnostic = format!("late_tag: snapshot={old_snapshot}, manifest-list={manifest_list}");
    assert!(
        cleanup
            .message()
            .contains("Expiration Applied with unexpectedly lost refs (files protected)")
    );
    assert!(cleanup.message().contains(&diagnostic), "{cleanup:?}");

    let posts = warehouse.requests_to("POST", EXPIRY_RACE_TABLE_PATH);
    let [expire, tag] = &posts[initial_posts..] else {
        panic!("expected exactly one expiration and one tag creation request");
    };
    let responses = warehouse.responses_to("POST", EXPIRY_RACE_TABLE_PATH);
    let [(tag_wire, 200), (expire_wire, 200)] = &responses[initial_posts..] else {
        panic!("the REST handler must apply both requests in tag, expire order");
    };
    assert_eq!(expire.body, expire_wire.body);
    assert_eq!(tag.body, tag_wire.body);
    let expire = expiry_race_request(expire);
    assert!(!expire.requirements.iter().any(|requirement| matches!(
        requirement,
        TableRequirement::RefSnapshotIdMatch { r#ref, .. } if r#ref == "late_tag"
    )));
    assert!(expire.updates.contains(&TableUpdate::RemoveSnapshots {
        snapshot_ids: vec![old_snapshot],
    }));
    let tag = expiry_race_request(tag);
    assert!(
        tag.requirements
            .contains(&ref_requirement("late_tag", None))
    );
    assert!(tag.updates.iter().any(|update| matches!(
        update,
        TableUpdate::SetSnapshotRef { ref_name, reference }
            if ref_name == "late_tag" && reference.snapshot_id == old_snapshot
    )));

    let after = read_expiry_race_table(&executor, &base, before.identifier());
    assert_eq!(
        after
            .metadata()
            .metadata_log()
            .last()
            .unwrap()
            .metadata_file,
        predecessor.metadata_location().unwrap()
    );
    assert!(!after.metadata().refs().contains_key("late_tag"));
    assert!(after.metadata().snapshot_by_id(old_snapshot).is_none());
    assert_eq!(
        after.metadata().current_snapshot_id(),
        before.metadata().current_snapshot_id()
    );
    assert_eq!(std::fs::read(manifest_path.path()).unwrap(), content);
}

#[test]
fn expiry_distinguishes_a_missing_snapshot_from_a_late_ref_http_rejection() {
    let (intercept, held) = hold_request(|request| {
        request.method == "POST"
            && request.path() == EXPIRY_RACE_TABLE_PATH
            && expiry_race_request(request).updates.iter().any(|update| {
                matches!(
                    update,
                    TableUpdate::SetSnapshotRef { ref_name, .. } if ref_name == "late_tag"
                )
            })
    });
    let (executor, warehouse, base, key) =
        adapter_with_catalog(RestTestCatalog::with_interceptor(intercept));
    let (before, old_snapshot) = expiry_race_table(&executor, &base);
    let initial_posts = warehouse.requests_to("POST", EXPIRY_RACE_TABLE_PATH).len();
    let refs = expiry_race_ref_session(&base);
    let tag_operation_id = novarocks_connector_types::testkit::connector_mutation_operation_id();
    let lease = expiry_race_maintenance_session(&base);
    let plan = executor
        .block_on(lease.plan_maintenance(explicit_expiry_request(&key, false)))
        .unwrap();
    let execute =
        ConnectorMetadataMaintenanceExecuteRequest::try_new(plan.clone(), context()).unwrap();
    let (expired, late) = std::thread::scope(|scope| {
        let mut held = held;
        let refs = &refs;
        let tag = scope.spawn(move || {
            refs.execute_operation(
                tag_operation_id,
                expiry_race_create_ref(refs, ConnectorRefKind::Tag, "late_tag", old_snapshot),
                context(),
            )
            .unwrap()
        });
        executor.block_on(held.reached());
        let expired = executor.block_on(lease.execute(execute)).unwrap();
        held.release();
        (expired, tag.join().unwrap())
    });
    assert!(matches!(
        expired,
        ExternalMutationOutcome::KnownCommitted {
            effect: ExternalMutationEffect::Applied,
            receipt,
            finalization: ExternalMutationFinalization::Complete,
            ..
        } if receipt.operation_id() == plan.operation_id()
    ));
    let ExternalMutationOutcome::CommitUnknown { evidence, .. } = late else {
        panic!("the previously sent ref must retain its unknown result: {late:?}");
    };
    assert_eq!(evidence.operation_id(), tag_operation_id);
    let after = read_expiry_race_table(&executor, &base, before.identifier());
    assert!(after.metadata().snapshot_by_id(old_snapshot).is_none());
    assert!(!after.metadata().refs().contains_key("late_tag"));
    assert_eq!(
        after.metadata().current_snapshot_id(),
        before.metadata().current_snapshot_id()
    );
    let posts = warehouse.requests_to("POST", EXPIRY_RACE_TABLE_PATH);
    let [tag, expire] = &posts[initial_posts..] else {
        panic!("expected exactly one late ref send and one expiry");
    };
    let responses = warehouse.responses_to("POST", EXPIRY_RACE_TABLE_PATH);
    let [(expire_wire, 200), (tag_wire, 400)] = &responses[initial_posts..] else {
        panic!("the real REST handler must apply expiry and then reject the dangling reference");
    };
    assert_eq!(tag.body, tag_wire.body);
    assert_eq!(expire.body, expire_wire.body);
    let tag = expiry_race_request(tag);
    assert!(
        tag.requirements
            .contains(&ref_requirement("late_tag", None))
    );
    assert!(tag.updates.iter().any(|update| matches!(
        update,
        TableUpdate::SetSnapshotRef { ref_name, reference }
            if ref_name == "late_tag" && reference.snapshot_id == old_snapshot
    )));
    let missing = refs
        .execute_operation(
            novarocks_connector_types::testkit::connector_mutation_operation_id(),
            expiry_race_create_ref(&refs, ConnectorRefKind::Tag, "late_tag", old_snapshot),
            context(),
        )
        .unwrap();
    assert!(matches!(
        missing,
        ExternalMutationOutcome::KnownUncommitted { failure, .. }
            if failure.kind() == ConnectorMutationFailureKind::NotFound
    ));
    assert_eq!(
        warehouse.requests_to("POST", EXPIRY_RACE_TABLE_PATH).len(),
        posts.len()
    );
}

fn expiry_race_table(
    executor: &tokio::runtime::Runtime,
    base: &IcebergMetadataMaintenanceAdapter,
) -> (crate::iceberg::table::Table, i64) {
    let table = create_local_table(executor, base);
    let ident = table.identifier();
    append_local_file(executor, base, ident, "old");
    let old = read_expiry_race_table(executor, base, ident)
        .metadata()
        .current_snapshot_id()
        .unwrap();
    append_local_file(executor, base, ident, "current");
    let current = read_expiry_race_table(executor, base, ident);
    assert_eq!(current.metadata().snapshots().len(), 2);
    assert_ne!(current.metadata().current_snapshot_id(), Some(old));
    (current, old)
}

fn read_expiry_race_table(
    executor: &tokio::runtime::Runtime,
    base: &IcebergMetadataMaintenanceAdapter,
    ident: &crate::iceberg::TableIdent,
) -> crate::iceberg::table::Table {
    executor.block_on(
        crate::catalog::admission_test_support::load_static_fixture_table(&base.runtime, ident),
    )
}

fn expiry_race_maintenance_session(
    base: &IcebergMetadataMaintenanceAdapter,
) -> novarocks_connector_api::connector::ConnectorMetadataMaintenanceSession {
    let adapter =
        IcebergMetadataMaintenanceAdapter::new(base.key.clone(), Arc::clone(&base.runtime))
            .unwrap();
    real_maintenance_lease(adapter)
}

fn expiry_race_ref_session(
    base: &IcebergMetadataMaintenanceAdapter,
) -> ConnectorCatalogMutationSession {
    let descriptor = base.descriptor.clone();
    let generation = base.key.incarnation;
    ConnectorCatalogMutationSession::new(
        descriptor.clone(),
        novarocks_connector_types::testkit::connector_control_runtime_id(),
        generation,
        Arc::new(crate::metadata::IcebergMetadata::new(
            descriptor,
            generation,
            Arc::clone(&base.runtime),
        )),
        || {},
    )
    .unwrap()
}

fn expiry_race_table_identity(refs: &ConnectorCatalogMutationSession) -> ConnectorTableIdentity {
    ConnectorTableIdentity {
        catalog_name: refs.descriptor().catalog_name.clone(),
        namespace: "maintenance_test".into(),
        table: "t".into(),
    }
}

fn expiry_race_create_ref(
    refs: &ConnectorCatalogMutationSession,
    kind: ConnectorRefKind,
    name: &str,
    snapshot_id: i64,
) -> ConnectorCatalogMutationOperation {
    ConnectorCatalogMutationOperation::AlterRef {
        table: expiry_race_table_identity(refs),
        action: ConnectorRefAction::Create {
            kind,
            name: name.into(),
            snapshot_id: Some(snapshot_id),
            policy: CreateOrReplacePolicy::FailIfExists,
        },
    }
}

fn is_expiry_race_commit(request: &RecordedRequest) -> bool {
    request.method == "POST"
        && request.path() == EXPIRY_RACE_TABLE_PATH
        && expiry_race_request(request)
            .updates
            .iter()
            .any(|update| matches!(update, TableUpdate::RemoveSnapshots { .. }))
}

fn expiry_race_request(request: &RecordedRequest) -> CommitTableRequest {
    serde_json::from_slice(&request.body).unwrap()
}

fn ref_requirement(name: &str, snapshot_id: Option<i64>) -> TableRequirement {
    TableRequirement::RefSnapshotIdMatch {
        r#ref: name.into(),
        snapshot_id,
    }
}

#[test]
fn committed_expiry_keeps_cleanup_failure_and_releases_the_exited_source() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    let (executor, _warehouse, base, key) = adapter();
    let table =
        create_local_table_with_version(&executor, &base, crate::iceberg::spec::FormatVersion::V3);
    append_local_file(&executor, &base, table.identifier(), "first");
    append_local_file(&executor, &base, table.identifier(), "second");
    let before = executor.block_on(
        crate::catalog::admission_test_support::load_static_fixture_table(
            &base.runtime,
            table.identifier(),
        ),
    );
    let head = before.metadata().current_snapshot_id();
    let retired_list = before
        .metadata()
        .snapshots()
        .find(|snapshot| Some(snapshot.snapshot_id()) != head)
        .unwrap()
        .manifest_list()
        .to_owned();
    let location = novarocks_fs::FsLocation::parse(&retired_list).unwrap();
    let blocked = std::path::Path::new(location.path()).to_owned();
    // The retired snapshot's exact manifest list becomes an unreadable
    // directory. REAL reclamation I/O must fail AFTER expiry publication;
    // no cleanup status or catalog verdict is injected.
    std::fs::remove_file(&blocked).unwrap();
    std::fs::create_dir(&blocked).unwrap();
    std::fs::write(blocked.join("retain"), b"unreclaimed").unwrap();
    let calls = Arc::new(AtomicUsize::new(0));
    let seen = calls.clone();
    let actual = recorded_adapter(
        &base,
        Arc::new(move |_, _| {
            seen.fetch_add(1, Ordering::SeqCst);
        }),
    );
    let lease = real_maintenance_lease(actual);
    let plan = executor
        .block_on(lease.plan_maintenance(local_planning_request(&key, true)))
        .unwrap();
    let execute =
        || ConnectorMetadataMaintenanceExecuteRequest::try_new(plan.clone(), context()).unwrap();
    let mut execution = lease.begin_execute(execute()).unwrap();
    let first = executor.block_on(execution.wait()).unwrap();
    assert_eq!(
        execution.cleanup_responsibility(),
        novarocks_connector_api::connector::ConnectorMetadataCleanupResponsibility::Disposed
    );
    let ExternalMutationOutcome::KnownCommitted {
        effect: ExternalMutationEffect::Applied,
        finalization,
        cleanup,
        ..
    } = &first
    else {
        panic!("metadata expiration publication must be proven")
    };
    assert_eq!(finalization, &ExternalMutationFinalization::Complete);
    assert!(matches!(cleanup, ExternalMutationFinalization::Failed(_)));
    let after = executor.block_on(
        crate::catalog::admission_test_support::load_static_fixture_table(
            &base.runtime,
            table.identifier(),
        ),
    );
    assert_eq!(after.metadata().current_snapshot_id(), head);
    assert_eq!(after.metadata().snapshots().len(), 1);
    assert_eq!(
        std::fs::read(blocked.join("retain")).unwrap(),
        b"unreclaimed"
    );
    assert_eq!(execution.retained_result().unwrap().unwrap(), first);
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[test]
fn v3_expiry_publishes_one_source_uuid_and_keeps_exactly_the_original_head() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    let (executor, _warehouse, base, key) = adapter();
    let table =
        create_local_table_with_version(&executor, &base, crate::iceberg::spec::FormatVersion::V3);
    append_local_file(&executor, &base, table.identifier(), "first");
    append_local_file(&executor, &base, table.identifier(), "second");
    let loaded = executor.block_on(
        crate::catalog::admission_test_support::load_static_fixture_table(
            &base.runtime,
            table.identifier(),
        ),
    );
    let head = loaded.metadata().current_snapshot_id().unwrap();
    let uuid = loaded.metadata().uuid();
    assert_eq!(loaded.metadata().snapshots().len(), 2);
    let calls = Arc::new(AtomicUsize::new(0));
    let seen = calls.clone();
    let actual = recorded_adapter(
        &base,
        Arc::new(move |requirements, _| {
            assert_eq!(seen.fetch_add(1, Ordering::SeqCst), 0);
            assert_eq!(
                requirements
                    .iter()
                    .filter_map(|r| {
                        if let crate::iceberg::TableRequirement::UuidMatch { uuid } = r {
                            Some(*uuid)
                        } else {
                            None
                        }
                    })
                    .collect::<Vec<_>>(),
                vec![uuid]
            );
        }),
    );
    let lease = real_maintenance_lease(actual);
    let plan = executor
        .block_on(lease.plan_maintenance(local_planning_request(&key, true)))
        .unwrap();
    let outcome =
        executor
            .block_on(lease.execute(
                ConnectorMetadataMaintenanceExecuteRequest::try_new(plan, context()).unwrap(),
            ))
            .unwrap();
    let ExternalMutationOutcome::KnownCommitted {
        cleanup: _,
        effect: ExternalMutationEffect::Applied,
        receipt,
        finalization: ExternalMutationFinalization::Complete,
    } = outcome
    else {
        panic!("V3 expiry must commit")
    };
    assert_eq!(receipt.summary().affected_versions, 1);
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    let after = executor.block_on(
        crate::catalog::admission_test_support::load_static_fixture_table(
            &base.runtime,
            table.identifier(),
        ),
    );
    assert_eq!(
        after.metadata().format_version(),
        crate::iceberg::spec::FormatVersion::V3
    );
    assert_eq!(after.metadata().current_snapshot_id(), Some(head));
    assert_eq!(
        after
            .metadata()
            .snapshots()
            .map(|snapshot| snapshot.snapshot_id())
            .collect::<Vec<_>>(),
        vec![head]
    );
}
#[test]
fn gc_disabled_real_lease_refuses_before_send_and_preserves_shared_source_rows_and_files() {
    use arrow::array::Int64Array;
    use arrow::datatypes::{DataType, Field, Schema as ArrowSchema};
    use arrow::record_batch::RecordBatch;
    use futures::TryStreamExt;
    use parquet::arrow::ArrowWriter;
    use std::sync::atomic::{AtomicUsize, Ordering};

    async fn rows(table: &crate::iceberg::table::Table, snapshot: Option<i64>) -> Vec<i64> {
        let mut builder = table.scan().select_all();
        if let Some(snapshot) = snapshot {
            builder = builder.snapshot_id(snapshot);
        }
        let scan = builder.build().unwrap();
        let batches = scan
            .to_arrow()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        let mut values = batches
            .iter()
            .flat_map(|batch| {
                batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .values()
                    .iter()
                    .copied()
            })
            .collect::<Vec<_>>();
        values.sort_unstable();
        values
    }

    let (executor, _warehouse, base, key) = adapter();
    let table = create_local_table(&executor, &base);
    // These are readable Parquet objects, not the synthetic bytes used by
    // append_local_file. An independent frozen source reads their rows.
    for value in [11_i64, 22] {
        let schema = Arc::new(ArrowSchema::new(vec![
            Field::new("id", DataType::Int64, false)
                .with_metadata(HashMap::from([("PARQUET:field_id".into(), "1".into())])),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(Int64Array::from(vec![value]))],
        )
        .unwrap();
        let mut bytes = Vec::new();
        let mut writer = ArrowWriter::try_new(&mut bytes, schema, None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        executor.block_on(async {
            let current = crate::catalog::admission_test_support::load_static_fixture_table(
                &base.runtime,
                table.identifier(),
            )
            .await;
            let path = format!(
                "{}/data/real-{value}.parquet",
                current.metadata().location()
            );
            let length = bytes.len() as u64;
            current
                .file_io()
                .new_output(&path)
                .unwrap()
                .write(Bytes::from(bytes))
                .await
                .unwrap();
            let file = crate::iceberg::spec::DataFileBuilder::default()
                .content(crate::iceberg::spec::DataContentType::Data)
                .file_path(path)
                .file_format(crate::iceberg::spec::DataFileFormat::Parquet)
                .record_count(1)
                .file_size_in_bytes(length)
                .partition(crate::iceberg::spec::Struct::empty())
                .build()
                .unwrap();
            let content = crate::commit::model::AddedContent::new_logical_data(
                file,
                current.metadata().default_partition_spec_id(),
            )
            .unwrap();
            crate::commit::run::append_contents_for_test(
                crate::metadata::IcebergMetadata::new(
                    base.descriptor.clone(),
                    key.incarnation,
                    Arc::clone(&base.runtime),
                ),
                current,
                vec![content],
                "main".into(),
                BTreeMap::new(),
            )
            .await
            .unwrap();
        });
    }
    let source = executor.block_on(
        crate::catalog::admission_test_support::load_static_fixture_table(
            &base.runtime,
            table.identifier(),
        ),
    );
    let read_source = || executor.block_on(rows(&source, None));
    assert_eq!(source.metadata().snapshots().len(), 2);
    assert_eq!(read_source(), vec![11, 22]);
    let copy_ident = crate::iceberg::TableIdent::new(
        source.identifier().namespace().clone(),
        "snapshot_copy".into(),
    );
    let copied_snapshot = executor.block_on(async {
        let outcome = crate::catalog::admission_test_support::publish_catalog_fixture(
            &base.runtime,
            key.incarnation,
            crate::catalog::catalog_request::CatalogPublicationRequest::CreateTable {
                namespace: crate::catalog::CatalogNamespaceName::new("maintenance_test"),
                creation: crate::iceberg::TableCreation::builder()
                    .name("snapshot_copy".into())
                    .schema(source.metadata().current_schema().as_ref().clone())
                    .format_version(crate::iceberg::spec::FormatVersion::V2)
                    .build(),
                no_op_if_exists: false,
            },
        )
        .await;
        assert!(matches!(
            outcome,
            crate::catalog::error::CatalogOutcome::KnownCommitted { .. }
        ));
        let copy = crate::catalog::admission_test_support::load_static_fixture_table(
            &base.runtime,
            &copy_ident,
        )
        .await;
        assert_ne!(copy.metadata().uuid(), source.metadata().uuid());
        let list = crate::manifest::load_manifest_list(
            source.metadata().current_snapshot().unwrap(),
            source.file_io(),
            source.metadata(),
        )
        .await
        .unwrap();
        let mut contents = Vec::new();
        for descriptor in list.entries() {
            let manifest = crate::manifest::load_manifest(descriptor, source.file_io())
                .await
                .unwrap();
            for entry in manifest.entries() {
                assert_ne!(entry.status, crate::iceberg::spec::ManifestStatus::Deleted);
                contents.push(
                    crate::commit::model::AddedContent::new_logical_data(
                        entry.data_file().clone(),
                        descriptor.partition_spec_id,
                    )
                    .unwrap(),
                );
            }
        }
        assert_eq!(contents.len(), 2);
        let connector = || {
            crate::metadata::IcebergMetadata::new(
                base.descriptor.clone(),
                key.incarnation,
                Arc::clone(&base.runtime),
            )
        };
        let copied_snapshot = crate::commit::run::append_contents_for_test(
            connector(),
            copy,
            contents,
            "main".into(),
            BTreeMap::new(),
        )
        .await
        .unwrap();
        let copy = crate::catalog::admission_test_support::load_static_fixture_table(
            &base.runtime,
            &copy_ident,
        )
        .await;
        assert_eq!(rows(&copy, None).await, vec![11, 22]);
        let copied_list = crate::manifest::load_manifest_list(
            copy.metadata().current_snapshot().unwrap(),
            copy.file_io(),
            copy.metadata(),
        )
        .await
        .unwrap();
        let mut shared_paths = Vec::new();
        for descriptor in copied_list.entries() {
            let manifest = crate::manifest::load_manifest(descriptor, copy.file_io())
                .await
                .unwrap();
            shared_paths.extend(
                manifest
                    .entries()
                    .iter()
                    .map(|entry| entry.data_file().file_path().to_owned()),
            );
        }
        shared_paths.sort();
        assert_eq!(
            shared_paths,
            vec![
                format!("{}/data/real-11.parquet", source.metadata().location()),
                format!("{}/data/real-22.parquet", source.metadata().location()),
            ]
        );

        // Overwrite the copy with a new physical object. The old shared
        // objects are now absent from its live head, but serve source.
        let bytes = source
            .file_io()
            .new_input(format!(
                "{}/data/real-11.parquet",
                source.metadata().location()
            ))
            .unwrap()
            .read()
            .await
            .unwrap();
        let replacement_path = format!("{}/data/replacement.parquet", copy.metadata().location());
        let length = bytes.len() as u64;
        copy.file_io()
            .new_output(&replacement_path)
            .unwrap()
            .write(bytes)
            .await
            .unwrap();
        let replacement = crate::iceberg::spec::DataFileBuilder::default()
            .content(crate::iceberg::spec::DataContentType::Data)
            .file_path(replacement_path)
            .file_format(crate::iceberg::spec::DataFileFormat::Parquet)
            .record_count(1)
            .file_size_in_bytes(length)
            .partition(crate::iceberg::spec::Struct::empty())
            .build()
            .unwrap();
        let preparation = context();
        let operation = IcebergCommitOperation::new(
            OperationToken::from_mutation(
                novarocks_connector_types::testkit::connector_mutation_operation_id(),
            ),
            copy.metadata().location(),
            base.runtime.resources().planning_binding().clone(),
            preparation.clone(),
            base.runtime.resources().catalog_runtime().clone(),
            OperationLimits::default(),
        )
        .unwrap();
        let attempt = operation.begin_attempt().unwrap();
        let intent = OperationIntent::new(OperationIntentParts {
            target: TableTarget {
                ident: copy_ident.clone(),
                uuid: Some(copy.metadata().uuid()),
            },
            target_ref: "main".into(),
            start: None,
            changes: FileChanges {
                added: vec![
                    crate::commit::model::AddedContent::new_logical_data(
                        replacement,
                        copy.metadata().default_partition_spec_id(),
                    )
                    .unwrap(),
                ],
                removed: Vec::new(),
            },
            dependencies: vec![Dependency::NoRead],
            protocol: crate::commit::model::CommitProtocol::Legacy,
            shape: RequestShape::SnapshotProducing,
            summary: BTreeMap::new(),
            token: operation.token(),
        })
        .unwrap();
        let mut engine = crate::commit::staging::StagingEngine::begin(
            crate::commit::staging::StagingBase::Existing {
                metadata: copy.metadata().clone(),
                metadata_location: copy.metadata_location().unwrap().into(),
            },
            &intent,
            &attempt,
        )
        .unwrap();
        engine
            .stage(&crate::commit::overwrite::ReplacementFixture(None))
            .await
            .unwrap();
        let frozen = engine.freeze().unwrap();
        let operations: Vec<_> = frozen
            .updates()
            .iter()
            .filter_map(|update| match update {
                crate::iceberg::TableUpdate::AddSnapshot { snapshot } => {
                    Some(snapshot.summary().operation.clone())
                }
                _ => None,
            })
            .collect();
        assert_eq!(operations, [crate::iceberg::spec::Operation::Overwrite]);
        let outcome = crate::catalog::admission_test_support::publish_frozen(
            Arc::clone(base.runtime.novarocks_catalog()),
            base.descriptor.clone(),
            key.incarnation,
            frozen,
            CatalogOperation::Append,
            preparation,
            None,
        )
        .await;
        assert!(matches!(
            outcome,
            crate::catalog::error::CatalogOutcome::KnownCommitted {
                effect: ExternalMutationEffect::Applied,
                finalization: ExternalMutationFinalization::Complete,
                ..
            }
        ));
        copied_snapshot
    });
    foreign_properties(
        base.runtime.resources().catalog_runtime().clone(),
        competing_adapter(&base),
        copy_ident.clone(),
        HashMap::from([("gc.enabled".into(), "false".into())]),
    );
    let target = executor.block_on(
        crate::catalog::admission_test_support::load_static_fixture_table(
            &base.runtime,
            &copy_ident,
        ),
    );
    assert_ne!(target.metadata().uuid(), source.metadata().uuid());
    assert_eq!(target.metadata().snapshots().len(), 2);
    assert!(target.metadata().snapshot_by_id(copied_snapshot).is_some());
    assert_ne!(
        target.metadata().current_snapshot().unwrap().snapshot_id(),
        copied_snapshot
    );
    assert_eq!(executor.block_on(rows(&target, None)), vec![11]);
    assert_eq!(
        executor.block_on(rows(&target, Some(copied_snapshot))),
        vec![11, 22]
    );
    let metadata_location = target.metadata_location().unwrap().to_owned();
    let metadata_bytes = executor
        .block_on(
            target
                .file_io()
                .new_input(&metadata_location)
                .unwrap()
                .read(),
        )
        .unwrap();
    let location = novarocks_fs::FsLocation::parse(source.metadata().location()).unwrap();
    let copy_location = novarocks_fs::FsLocation::parse(target.metadata().location()).unwrap();
    let inventory = || {
        inventory_without_private_artifacts(std::path::Path::new(location.path()))
            .into_iter()
            .chain(inventory_without_private_artifacts(std::path::Path::new(
                copy_location.path(),
            )))
            .filter(|path| path.is_file())
            .map(|path| {
                let bytes = std::fs::read(&path).unwrap();
                (path, bytes)
            })
            .collect::<BTreeMap<_, _>>()
    };
    let physical_before = inventory();
    let sends = Arc::new(AtomicUsize::new(0));
    let observed = Arc::clone(&sends);
    let lease = real_maintenance_lease(recorded_adapter(
        &base,
        Arc::new(move |_, _| {
            observed.fetch_add(1, Ordering::SeqCst);
        }),
    ));
    let handle = ConnectorTableHandle::try_new(key.catalog_name.clone(), Bytes::from_static(
        br#"{"namespace":"maintenance_test","table":"snapshot_copy","metadata_location":null,"table_info":null,"metadata_columns":[],"metadata_table_type":null,"prepared_files":[],"explicit_files":null}"#,
    )).unwrap();
    let plan = executor
        .block_on(
            lease.plan_maintenance(
                ConnectorMetadataMaintenancePlanningRequest::try_new(
                    novarocks_connector_types::testkit::connector_mutation_operation_id(),
                    key.clone(),
                    ConnectorMetadataMaintenanceOperation::expire_snapshots(
                        handle,
                        i64::MAX,
                        Some(1),
                        novarocks_connector_api::connector::ConnectorExpireSnapshotsExecute {
                            retention: novarocks_connector_types::ConnectorMaintenanceRetention {
                                requested: novarocks_connector_types::ConnectorMaintenanceDuration::SEVEN_DAYS,
                                session_minimum: None,
                            },
                            clean_expired_metadata: false,
                        },
                    )
                    .unwrap(),
                    context(),
                )
                .unwrap(),
            ),
        )
        .unwrap();
    let fixed_payload = plan.connector_payload().clone();
    let fixed_intent = plan.intent_digest();
    let outcome = executor
        .block_on(lease.execute(
            ConnectorMetadataMaintenanceExecuteRequest::try_new(plan.clone(), context()).unwrap(),
        ))
        .unwrap();
    let ExternalMutationOutcome::KnownUncommitted { failure, cleanup } = outcome else {
        panic!("gc.enabled=false must reject the real maintenance entry before publication")
    };
    assert_eq!(failure.kind(), ConnectorMutationFailureKind::Unsupported);
    assert!(failure.message().contains("gc.enabled is false"));
    assert_eq!(cleanup, ExternalMutationFinalization::Complete);
    assert_eq!(sends.load(Ordering::SeqCst), 0);
    assert_eq!(plan.connector_payload(), &fixed_payload);
    assert_eq!(plan.intent_digest(), fixed_intent);
    let current = executor.block_on(
        crate::catalog::admission_test_support::load_static_fixture_table(
            &base.runtime,
            &copy_ident,
        ),
    );
    assert_eq!(
        current.metadata_location(),
        Some(metadata_location.as_str())
    );
    assert_eq!(current.metadata().uuid(), target.metadata().uuid());
    assert_eq!(current.metadata().refs(), target.metadata().refs());
    assert_eq!(
        executor
            .block_on(
                current
                    .file_io()
                    .new_input(&metadata_location)
                    .unwrap()
                    .read()
            )
            .unwrap(),
        metadata_bytes
    );
    assert_eq!(
        inventory(),
        physical_before,
        "No metadata, manifest, data or planning object may change"
    );
    assert_eq!(
        read_source(),
        vec![11, 22],
        "The independently retained source remains readable"
    );
}

fn explicit_expiry_request(
    key: &LocalConnectorBindingKey,
    clean_expired_metadata: bool,
) -> ConnectorMetadataMaintenancePlanningRequest {
    use novarocks_connector_api::connector::ConnectorExpireSnapshotsExecute;
    use novarocks_connector_types::{ConnectorMaintenanceDuration, ConnectorMaintenanceRetention};
    let legacy = local_planning_request(key, true);
    ConnectorMetadataMaintenancePlanningRequest::try_new(
        legacy.operation_id(),
        key.clone(),
        ConnectorMetadataMaintenanceOperation::expire_snapshots(
            legacy.operation().table().clone(),
            i64::MAX,
            None,
            ConnectorExpireSnapshotsExecute {
                retention: ConnectorMaintenanceRetention {
                    requested: ConnectorMaintenanceDuration::parse("7d").unwrap(),
                    session_minimum: None,
                },
                clean_expired_metadata,
            },
        )
        .unwrap(),
        context(),
    )
    .unwrap()
}

async fn publish_expiry_fixture_updates(
    catalog: &IcebergMetadataMaintenanceAdapter,
    ident: &crate::iceberg::TableIdent,
    updates: Vec<crate::iceberg::TableUpdate>,
) {
    publish_fixture_updates(
        catalog,
        ident,
        updates,
        RequestShape::MetadataOnly,
        CatalogOperation::AlterSchema,
    )
    .await;
}

async fn publish_fixture_updates(
    catalog: &IcebergMetadataMaintenanceAdapter,
    ident: &crate::iceberg::TableIdent,
    updates: Vec<crate::iceberg::TableUpdate>,
    shape: RequestShape,
    kind: CatalogOperation,
) {
    let table =
        crate::catalog::admission_test_support::load_static_fixture_table(&catalog.runtime, ident)
            .await;
    let operation = OperationToken::from_mutation(
        novarocks_connector_types::testkit::connector_mutation_operation_id(),
    );
    let preparation = context();
    let frozen = crate::commit::staging::freeze_existing_change(
        ident.clone(),
        "main",
        table.metadata(),
        table.metadata_location().unwrap(),
        shape,
        AttemptToken::new(operation, 0),
        PreparedChange {
            requirements: vec![],
            updates,
        },
        &preparation,
    )
    .unwrap();
    let outcome = crate::catalog::admission_test_support::publish_frozen(
        Arc::clone(catalog.runtime.novarocks_catalog()),
        catalog.descriptor.clone(),
        catalog.key.incarnation,
        frozen,
        kind,
        preparation,
        None,
    )
    .await;
    assert!(
        matches!(
            outcome,
            crate::catalog::error::CatalogOutcome::KnownCommitted { .. }
        ),
        "{outcome:?}"
    );
}

async fn seed_expiry_dictionaries(
    catalog: &IcebergMetadataMaintenanceAdapter,
    ident: &crate::iceberg::TableIdent,
) {
    use crate::iceberg::TableUpdate;
    use crate::iceberg::spec::{
        NestedField, PrimitiveType, Schema, Transform, Type, UnboundPartitionSpec,
    };
    for (id, buckets) in [(1, 4), (2, 8)] {
        let schema = Schema::builder()
            .with_schema_id(id)
            .with_fields(vec![
                Arc::new(NestedField::required(
                    1,
                    "id",
                    Type::Primitive(PrimitiveType::Long),
                )),
                Arc::new(NestedField::optional(
                    2,
                    format!("extra_{id}"),
                    Type::Primitive(PrimitiveType::Long),
                )),
            ])
            .build()
            .unwrap();
        let spec = UnboundPartitionSpec::builder()
            .add_partition_field(1, format!("id_bucket_{id}"), Transform::Bucket(buckets))
            .unwrap()
            .build();
        publish_expiry_fixture_updates(
            catalog,
            ident,
            vec![
                TableUpdate::AddSchema { schema },
                TableUpdate::SetCurrentSchema { schema_id: -1 },
                TableUpdate::AddSpec { spec },
                TableUpdate::SetDefaultSpec { spec_id: -1 },
                TableUpdate::SetProperties {
                    updates: HashMap::from([(
                        "history.expire.min-snapshots-to-keep".into(),
                        "2".into(),
                    )]),
                },
            ],
        )
        .await;
    }
}

fn expiry_manifest_cpu(adapter: &IcebergMetadataMaintenanceAdapter) -> Arc<ObservationCpu> {
    let (release, footer) = tokio::sync::oneshot::channel();
    release.send(()).unwrap();
    Arc::new(ObservationCpu {
        descriptor: adapter.descriptor.clone(),
        epoch: adapter.key.incarnation,
        calls: std::sync::atomic::AtomicUsize::new(0),
        first_receipt: Mutex::new(None),
        footer: Mutex::new(footer),
        closed: std::sync::atomic::AtomicBool::new(false),
    })
}

#[test]
fn clean_expired_metadata_replans_dictionary_only_commit_on_confirmed_conflict() {
    use crate::iceberg::{TableRequirement, TableUpdate};
    use std::sync::atomic::{AtomicUsize, Ordering};
    let (executor, _warehouse, base, key) = adapter();
    let table = create_local_table(&executor, &base);
    append_local_file(&executor, &base, table.identifier(), "retained");
    executor.block_on(seed_expiry_dictionaries(&base, table.identifier()));
    let before = executor.block_on(
        crate::catalog::admission_test_support::load_static_fixture_table(
            &base.runtime,
            table.identifier(),
        ),
    );
    let head = before.metadata().current_snapshot_id();
    assert_eq!(before.metadata().schemas_iter().len(), 3);
    assert_eq!(before.metadata().partition_specs_iter().len(), 3);
    let calls = Arc::new(AtomicUsize::new(0));
    let count = calls.clone();
    let competitor = competing_adapter(&base);
    let runtime = base.runtime.resources().catalog_runtime().clone();
    let ident = table.identifier().clone();
    let actual = recorded_adapter(
        &base,
        Arc::new(move |requirements, updates| {
            let ordinal = count.fetch_add(1, Ordering::SeqCst);
            let (current, removals) = match ordinal {
                0 => (2, vec![1]),
                1 => (1, vec![2]),
                _ => panic!("unexpected expiry send"),
            };
            assert!(
                requirements.contains(&TableRequirement::CurrentSchemaIdMatch {
                    current_schema_id: current
                })
            );
            assert!(
                requirements.contains(&TableRequirement::DefaultSpecIdMatch {
                    default_spec_id: current
                })
            );
            assert!(
                requirements.contains(&TableRequirement::RefSnapshotIdMatch {
                    r#ref: "main".to_owned(),
                    snapshot_id: head
                })
            );
            assert!(matches!(updates, [
            TableUpdate::RemovePartitionSpecs { spec_ids },
            TableUpdate::RemoveSchemas { schema_ids },
            TableUpdate::SetProperties { updates: marker },
        ] if spec_ids == &removals && schema_ids == &removals && marker.contains_key(MARKER_PROPERTY)));
            if ordinal == 0 {
                let competitor = competitor.clone();
                let ident = ident.clone();
                runtime
                    .block_on(async move {
                        publish_expiry_fixture_updates(
                            &competitor,
                            &ident,
                            vec![
                                TableUpdate::SetCurrentSchema { schema_id: 1 },
                                TableUpdate::SetDefaultSpec { spec_id: 1 },
                                TableUpdate::SetProperties {
                                    updates: HashMap::from([(
                                        "history.expire.min-snapshots-to-keep".into(),
                                        "9".into(),
                                    )]),
                                },
                            ],
                        )
                        .await;
                    })
                    .unwrap();
            }
        }),
    );
    let cpu = expiry_manifest_cpu(&actual);
    let lease = real_maintenance_lease(actual);
    let plan = executor
        .block_on(lease.plan_maintenance(explicit_expiry_request(&key, true)))
        .unwrap();
    let payload: IcebergMetadataMaintenancePlanPayloadV1 =
        decode_canonical_json(plan.connector_payload(), "explicit expiry plan").unwrap();
    assert_eq!(payload.version, 3);
    assert_eq!(payload.retain_last, Some(2));
    let outcome = executor
        .block_on(
            lease.execute(
                ConnectorMetadataMaintenanceExecuteRequest::try_new(
                    plan,
                    context().with_metadata_cpu(cpu.clone()),
                )
                .unwrap(),
            ),
        )
        .unwrap();
    let ExternalMutationOutcome::KnownCommitted {
        effect: ExternalMutationEffect::Applied,
        receipt,
        cleanup: ExternalMutationFinalization::Complete,
        ..
    } = outcome
    else {
        panic!("dictionary-only expiration must commit once")
    };
    assert_eq!(receipt.summary().affected_versions, 0);
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    assert_eq!(cpu.calls.load(Ordering::SeqCst), 2);
    let after = executor.block_on(
        crate::catalog::admission_test_support::load_static_fixture_table(
            &base.runtime,
            table.identifier(),
        ),
    );
    assert_eq!(after.metadata().current_snapshot_id(), head);
    assert_ne!(after.metadata_location(), before.metadata_location());
    for id in [0, 1] {
        assert!(after.metadata().schema_by_id(id).is_some());
        assert!(after.metadata().partition_spec_by_id(id).is_some());
    }
    assert!(after.metadata().schema_by_id(2).is_none());
    assert!(after.metadata().partition_spec_by_id(2).is_none());
    assert_eq!(
        after.metadata().properties()["history.expire.min-snapshots-to-keep"],
        "9"
    );
}

#[test]
fn dictionary_only_expiration_unknown_requires_the_original_marker() {
    exercise_dictionary_reply_loss(false);
    exercise_dictionary_reply_loss(true);
}

fn exercise_dictionary_reply_loss(applied: bool) {
    use std::sync::atomic::{AtomicUsize, Ordering};
    let (executor, _warehouse, base, key) = adapter();
    let table = create_local_table(&executor, &base);
    append_local_file(&executor, &base, table.identifier(), "retained");
    executor.block_on(seed_expiry_dictionaries(&base, table.identifier()));
    let calls = Arc::new(AtomicUsize::new(0));
    let counted = calls.clone();
    let record = Arc::new(move |_: &[TableRequirement], _: &[TableUpdate]| {
        counted.fetch_add(1, Ordering::SeqCst);
    });
    let catalog = Arc::clone(base.runtime.novarocks_catalog());
    let owner = if applied {
        crate::catalog::admission_test_support::all_admitted_recording_with_lost_reply(
            catalog, record,
        )
    } else {
        crate::catalog::admission_test_support::all_admitted_recording_with_snapshot_trace_and_send_fault(
            catalog,record,Arc::default(),Arc::new(Mutex::new(Some(crate::iceberg::ErrorKind::Unexpected))),
        )
    };
    let runtime = IcebergMetadataContext::with_catalog_for_test(
        base.runtime.control_state().clone(),
        base.runtime.resources().clone(),
        owner,
    );
    let actual = IcebergMetadataMaintenanceAdapter::new(key.clone(), Arc::new(runtime)).unwrap();
    let cpu = expiry_manifest_cpu(&actual);
    let lease = real_maintenance_lease(actual);
    let plan = executor
        .block_on(lease.plan_maintenance(explicit_expiry_request(&key, true)))
        .unwrap();
    let request = || {
        ConnectorMetadataMaintenanceExecuteRequest::try_new(
            plan.clone(),
            context().with_metadata_cpu(cpu.clone()),
        )
        .unwrap()
    };
    let outcome = executor.block_on(lease.execute(request())).unwrap();
    let after = executor.block_on(
        crate::catalog::admission_test_support::load_static_fixture_table(
            &base.runtime,
            table.identifier(),
        ),
    );
    let raw = serde_json::to_value(after.metadata()).unwrap();
    if !applied {
        assert!(matches!(
            outcome,
            ExternalMutationOutcome::CommitUnknown { .. }
        ));
        assert!(after.metadata().schema_by_id(1).is_some());
        assert!(after.metadata().partition_spec_by_id(1).is_some());
        assert!(raw["properties"].get(MARKER_PROPERTY).is_none());
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        return;
    }
    assert!(after.metadata().schema_by_id(1).is_none());
    assert!(after.metadata().partition_spec_by_id(1).is_none());
    assert!(raw["properties"].get(MARKER_PROPERTY).is_some());
    assert!(matches!(
        outcome,
        ExternalMutationOutcome::KnownCommitted {
            effect: ExternalMutationEffect::Applied,
            ..
        }
    ));
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(cpu.calls.load(Ordering::SeqCst), 1);
}

#[test]
fn explicit_expiry_with_an_admitted_retention_still_respects_disabled_gc() {
    let (executor, _warehouse, base, key) = adapter();
    let table = create_local_table(&executor, &base);
    foreign_properties(
        base.runtime.resources().catalog_runtime().clone(),
        competing_adapter(&base),
        table.identifier().clone(),
        HashMap::from([("gc.enabled".into(), "false".into())]),
    );
    let request = explicit_expiry_request(&key, false);
    let plan = executor.block_on(base.plan_maintenance(request)).unwrap();
    let execution = ConnectorMetadataMaintenanceExecuteRequest::try_new(plan, context()).unwrap();
    let ExternalMutationOutcome::KnownUncommitted { failure, .. } =
        executor.block_on(base.execute(execution)).unwrap()
    else {
        panic!("an allowed duration does not bypass GC admission")
    };
    assert_eq!(failure.kind(), ConnectorMutationFailureKind::Unsupported);
    assert!(failure.message().contains("gc.enabled is false"));
}

#[test]
fn explicit_expiry_freezes_default_keep_count_when_retry_observes_a_new_table_property() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    let ((executor, _warehouse, base, key), conflict) = adapter_with_commit_conflicts();
    let table = create_local_table(&executor, &base);
    for name in ["old", "head"] {
        append_local_file(&executor, &base, table.identifier(), name);
    }
    let calls = Arc::new(AtomicUsize::new(0));
    let observed = calls.clone();
    let competing = competing_adapter(&base);
    let runtime = base.runtime.resources().catalog_runtime().clone();
    let ident = table.identifier().clone();
    let actual = recorded_adapter(
        &base,
        Arc::new(move |_, updates| {
            assert!(updates.iter().any(|update| matches!(update,
            crate::iceberg::TableUpdate::RemoveSnapshots { snapshot_ids } if snapshot_ids.len() == 1
        )));
            if observed.fetch_add(1, Ordering::SeqCst) == 0 {
                foreign_properties(
                    runtime.clone(),
                    competing.clone(),
                    ident.clone(),
                    HashMap::from([("history.expire.min-snapshots-to-keep".into(), "3".into())]),
                );
                conflict.store(true, Ordering::SeqCst);
            }
        }),
    );
    let lease = real_maintenance_lease(actual);
    let plan = executor
        .block_on(lease.plan_maintenance(explicit_expiry_request(&key, false)))
        .unwrap();
    let payload: IcebergMetadataMaintenancePlanPayloadV1 = decode_canonical_json(
        plan.connector_payload(),
        "explicit expiry plan default count",
    )
    .unwrap();
    assert_eq!(payload.retain_last, Some(1));
    assert_eq!(payload.table_uuid, table.metadata().uuid().to_string());
    let original_payload = plan.connector_payload().clone();
    let intent = plan.intent_digest();
    let outcome = executor
        .block_on(lease.execute(
            ConnectorMetadataMaintenanceExecuteRequest::try_new(plan.clone(), context()).unwrap(),
        ))
        .unwrap();
    let ExternalMutationOutcome::KnownCommitted {
        effect: ExternalMutationEffect::Applied,
        receipt,
        ..
    } = outcome
    else {
        panic!("expired ancestor must be removed using the frozen count")
    };
    assert_eq!(receipt.summary().affected_versions, 1);
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    let attempt: serde_json::Value = serde_json::from_slice(receipt.connector_payload()).unwrap();
    assert_eq!(attempt["attempt_ordinal"], 1);
    assert_eq!(plan.connector_payload(), &original_payload);
    assert_eq!(plan.intent_digest(), intent);
    assert_eq!(receipt.plan_digest(), plan.plan_digest());
    assert_eq!(receipt.intent_digest(), intent);
    let after = executor.block_on(
        crate::catalog::admission_test_support::load_static_fixture_table(
            &base.runtime,
            table.identifier(),
        ),
    );
    assert_eq!(after.metadata().snapshots().len(), 1);
    assert_eq!(
        after.metadata().properties()["history.expire.min-snapshots-to-keep"],
        "3"
    );
}

fn refresh_request(
    key: &LocalConnectorBindingKey,
    original: &crate::iceberg::table::Table,
    cutoff: i64,
    batch: u32,
) -> ConnectorMetadataMaintenancePlanningRequest {
    use novarocks_connector_api::connector::{
        ConnectorMvMaintenanceTarget, ConnectorMvStorageRole,
    };
    let metadata = original.metadata();
    let table = IcebergTablePayload {
        credential_set:None,namespace: original.identifier().namespace.to_url_string(),
        table: original.identifier().name.clone(),
        metadata_location: original.metadata_location().map(str::to_owned),
        table_info: Some(crate::scan_model::IcebergTableInfo {
            catalog: key.catalog_name.as_str().into(),
            namespace: original.identifier().namespace.to_url_string(),
            table: original.identifier().name.clone(),
            table_uuid: Some(metadata.uuid().to_string()),
            current_snapshot_id: metadata.current_snapshot_id(),
            schema_id: metadata.current_schema_id(),
            location: metadata.location().to_owned(),
            schema: crate::schema_facts::iceberg_schema_def(metadata.current_schema()),
            serialized_metadata: Some(serde_json::to_string(metadata).unwrap()),
        }),
        metadata_columns: Vec::new(),
        metadata_table_type: None,
        prepared_files: Vec::new(),
        explicit_files: None,
    };
    let handle = ConnectorTableHandle::try_new(
        key.catalog_name.clone(),
        serde_json::to_vec(&table).unwrap().into(),
    )
    .unwrap();
    let target = ConnectorMvMaintenanceTarget {
        role: ConnectorMvStorageRole::Result,
        object: crate::document_storage::observation::table_object_id(metadata).unwrap(),
    };
    ConnectorMetadataMaintenancePlanningRequest::try_new(
        novarocks_connector_types::testkit::connector_mutation_operation_id(),
        key.clone(),
        ConnectorMetadataMaintenanceOperation::refresh_snapshot_expiry(
            handle, target, cutoff, batch,
        )
        .unwrap(),
        context(),
    )
    .unwrap()
}

fn execute_refresh(
    executor: &tokio::runtime::Runtime,
    adapter: &IcebergMetadataMaintenanceAdapter,
    request: ConnectorMetadataMaintenancePlanningRequest,
    context: ConnectorRequestContext,
) -> (ConnectorMetadataMaintenanceOutcome, RefreshLog) {
    use novarocks_connector_api::connector::ConnectorMetadataCleanupResponsibility as Cleanup;
    let plan = executor
        .block_on(adapter.plan_maintenance(request))
        .unwrap();
    let original = || {
        ConnectorMetadataMaintenanceExecuteRequest::try_new(plan.clone(), context.clone()).unwrap()
    };
    let mut active = adapter.begin_execute(original()).unwrap();
    assert!(adapter.begin_execute(original()).is_err());
    assert_eq!(active.cleanup_responsibility(), Cleanup::Retained);
    let log = RefreshLog::default();
    let outcome =
        tracing::subscriber::with_default(log.clone(), || executor.block_on(active.wait()))
            .unwrap();
    assert_eq!(active.cleanup_responsibility(), Cleanup::Disposed);
    assert_eq!(active.retained_result().unwrap().unwrap(), outcome);
    assert!(
        !adapter
            .active
            .lock()
            .unwrap()
            .contains_key(&plan.operation_id())
    );
    (outcome, log)
}

fn assert_expired(
    outcome: &ConnectorMetadataMaintenanceOutcome,
    expected: ExternalMutationEffect,
    snapshots: u64,
) {
    let ExternalMutationOutcome::KnownCommitted {
        effect, receipt, ..
    } = outcome
    else {
        panic!("expected confirmed expiration: {outcome:?}")
    };
    assert_eq!(*effect, expected);
    assert_eq!(receipt.summary().affected_versions, snapshots);
}

fn retired_list(table: &crate::iceberg::table::Table, id: i64) -> std::path::PathBuf {
    let path = table.metadata().snapshot_by_id(id).unwrap().manifest_list();
    std::path::PathBuf::from(novarocks_fs::FsLocation::parse(path).unwrap().path())
}

#[test]
fn refresh_requires_the_original_handle_and_freezes_only_its_identity() {
    use novarocks_connector_api::connector::{
        ConnectorMvMaintenanceTarget, ConnectorMvStorageRole,
    };
    let (executor, warehouse, base, key) = adapter();
    let table = create_local_table(&executor, &base);
    let request = refresh_request(&key, &table, 0, 2);
    let before = warehouse.requests().len();
    let target = request.operation().mv_target().unwrap().clone();
    let other = ConnectorMvMaintenanceTarget {
        role: ConnectorMvStorageRole::AggregateState,
        object: novarocks_connector_types::ConnectorTableObjectId::try_new(Bytes::from_static(
            b"foreign",
        ))
        .unwrap(),
    };
    for (handle, expected) in [
        (
            local_planning_request(&key, true)
                .operation()
                .table()
                .clone(),
            target,
        ),
        (request.operation().table().clone(), other),
    ] {
        let invalid = ConnectorMetadataMaintenancePlanningRequest::try_new(
            request.operation_id(),
            key.clone(),
            ConnectorMetadataMaintenanceOperation::refresh_snapshot_expiry(handle, expected, 0, 2)
                .unwrap(),
            context(),
        )
        .unwrap();
        assert!(executor.block_on(base.plan_maintenance(invalid)).is_err());
    }
    let plan = executor.block_on(base.plan_maintenance(request)).unwrap();
    assert_eq!(warehouse.requests().len(), before);
    let payload = base.payload_for_plan(&plan).unwrap();
    assert_eq!(payload.table_uuid, table.metadata().uuid().to_string());
    assert_eq!(payload.mv_role, Some(MvRole::Result));
    assert_eq!(payload.max_snapshots_to_expire, Some(2));
    assert!(payload.retain_last.is_none());
    assert!(!payload.clean_expired_metadata);
    for variant in [
        IcebergMetadataMaintenancePlanPayloadV1 {
            mv_role: Some(MvRole::AggregateState),
            ..payload.clone()
        },
        IcebergMetadataMaintenancePlanPayloadV1 {
            older_than_ms: Some(1),
            ..payload.clone()
        },
        IcebergMetadataMaintenancePlanPayloadV1 {
            table_uuid: uuid::Uuid::now_v7().to_string(),
            ..payload.clone()
        },
        IcebergMetadataMaintenancePlanPayloadV1 {
            max_snapshots_to_expire: Some(1),
            ..payload.clone()
        },
        IcebergMetadataMaintenancePlanPayloadV1 {
            retain_last: Some(1),
            ..payload.clone()
        },
        IcebergMetadataMaintenancePlanPayloadV1 {
            clean_expired_metadata: true,
            ..payload.clone()
        },
    ] {
        assert_ne!(intent_digest(&variant).unwrap(), plan.intent_digest());
        assert!(validate_payload_for_plan(&plan, &variant).is_err());
    }
}

#[test]
fn refresh_preparation_order_and_no_op_share_one_complete_observation() {
    for (enabled, gc, cutoff, reason, candidate, path) in [
        (
            Some(" fAlSe "),
            false,
            i64::MAX,
            "table_disabled",
            None,
            true,
        ),
        (Some("false"), true, 0, "table_disabled", None, false),
        (Some("true"), false, 0, "no_candidates", None, false),
        (None, true, i64::MAX, "no_updates", Some(0), false),
        (
            Some("true"),
            false,
            i64::MAX,
            "retention_failed",
            None,
            false,
        ),
        (None, true, i64::MAX, "unsupported_table", None, true),
    ] {
        let (executor, warehouse, base, key) = adapter();
        let table = create_local_table(&executor, &base);
        append_local_file(&executor, &base, table.identifier(), "original");
        let mut properties = HashMap::from([("gc.enabled".into(), gc.to_string())]);
        if let Some(enabled) = enabled {
            properties.insert("novarocks.maintenance.enabled".into(), enabled.into());
        }
        if path {
            properties.insert(
                "write.location-provider.impl".into(),
                "custom.Writer".into(),
            );
        }
        foreign_properties(
            base.runtime.resources().catalog_runtime().clone(),
            competing_adapter(&base),
            table.identifier().clone(),
            properties,
        );
        let current = read_expiry_race_table(&executor, &base, table.identifier());
        let original = retired_list(&current, current.metadata().current_snapshot_id().unwrap());
        let request = refresh_request(&key, &table, cutoff, 200);
        let id = request.operation_id();
        let reads = warehouse.requests_to("GET", EXPIRY_RACE_TABLE_PATH).len();
        let posts = warehouse.requests_to("POST", EXPIRY_RACE_TABLE_PATH).len();
        let (outcome, log) = execute_refresh(&executor, &base, request, context());
        log.assert_events(id, &[(reason, candidate)], None);
        if matches!(reason, "retention_failed" | "unsupported_table") {
            let ExternalMutationOutcome::KnownUncommitted {
                failure,
                cleanup: ExternalMutationFinalization::Complete,
            } = outcome
            else {
                panic!("{outcome:?}")
            };
            assert_eq!(failure.kind(), ConnectorMutationFailureKind::Unsupported);
        } else {
            assert_expired(&outcome, ExternalMutationEffect::NoOp, 0);
        }
        assert_eq!(
            warehouse.requests_to("GET", EXPIRY_RACE_TABLE_PATH).len(),
            reads + 1
        );
        assert_eq!(
            warehouse.requests_to("POST", EXPIRY_RACE_TABLE_PATH).len(),
            posts
        );
        assert!(original.is_file());
        let after = read_expiry_race_table(&executor, &base, table.identifier());
        assert!(!after.metadata().properties().contains_key(MARKER_PROPERTY));
    }
}

#[test]
fn refresh_missing_initial_table_and_invalid_retry_policy_do_not_enter_unknown() {
    let (executor, warehouse, base, key) = adapter();
    let table = create_local_table(&executor, &base);
    // The second independent catalog has never contained the published table.
    let (_other_executor, other_warehouse, missing, other_key) = adapter();
    let request = refresh_request(&other_key, &table, i64::MAX, 200);
    let id = request.operation_id();
    let (outcome, log) = execute_refresh(&executor, &missing, request, context());
    assert!(matches!(
        outcome,
        ExternalMutationOutcome::KnownUncommitted {
            cleanup: ExternalMutationFinalization::Complete,
            ..
        }
    ));
    log.assert_events(id, &[("load_failed", None)], None);
    assert_eq!(
        other_warehouse
            .requests_to("GET", EXPIRY_RACE_TABLE_PATH)
            .len(),
        1
    );
    assert!(
        other_warehouse
            .requests_to("POST", EXPIRY_RACE_TABLE_PATH)
            .is_empty()
    );

    append_local_file(&executor, &base, table.identifier(), "head");
    foreign_properties(
        base.runtime.resources().catalog_runtime().clone(),
        competing_adapter(&base),
        table.identifier().clone(),
        HashMap::from([("commit.retry.num-retries".into(), "not-an-integer".into())]),
    );
    let before = warehouse.requests_to("GET", EXPIRY_RACE_TABLE_PATH).len();
    let posts = warehouse.requests_to("POST", EXPIRY_RACE_TABLE_PATH).len();
    let request = refresh_request(&key, &table, i64::MAX, 1);
    let id = request.operation_id();
    let (outcome, log) = execute_refresh(&executor, &base, request, context());
    assert!(matches!(
        outcome,
        ExternalMutationOutcome::KnownUncommitted {
            cleanup: ExternalMutationFinalization::Complete,
            ..
        }
    ));
    log.assert_events(id, &[("preparation_failed", None)], None);
    assert_eq!(
        warehouse.requests_to("GET", EXPIRY_RACE_TABLE_PATH).len(),
        before + 1
    );
    assert_eq!(
        warehouse.requests_to("POST", EXPIRY_RACE_TABLE_PATH).len(),
        posts
    );
}

#[test]
fn refresh_batch_is_converted_once_and_the_retry_is_not_truncated() {
    for (batch, concurrent, expected) in
        [(2, false, 2), (4, false, 3), (200, false, 3), (2, true, 3)]
    {
        let (executor, warehouse, base, key) = adapter();
        let table = create_local_table(&executor, &base);
        for file in ["one", "two", "three", "four"] {
            append_local_file(&executor, &base, table.identifier(), file);
        }
        let original = read_expiry_race_table(&executor, &base, table.identifier());
        let mut ids = original
            .metadata()
            .snapshots()
            .map(|s| (s.sequence_number(), s.snapshot_id()))
            .collect::<Vec<_>>();
        ids.sort_unstable();
        let sends = Arc::new(Mutex::new(Vec::new()));
        let recorded = sends.clone();
        let competitor = competing_adapter(&base);
        let runtime = base.runtime.resources().catalog_runtime().clone();
        let ident = table.identifier().clone();
        let uuid = table.metadata().uuid();
        let actual = recorded_adapter(
            &base,
            Arc::new(move |requirements, updates| {
                assert!(requirements.contains(&TableRequirement::UuidMatch { uuid }));
                assert!(updates.iter().any(|u| matches!(u,TableUpdate::SetProperties{updates} if updates.contains_key(MARKER_PROPERTY))));
                let mut captured = recorded.lock().unwrap();
                let removed = updates
                    .iter()
                    .find_map(|u| match u {
                        TableUpdate::RemoveSnapshots { snapshot_ids } => Some(snapshot_ids.len()),
                        _ => None,
                    })
                    .unwrap();
                captured.push(removed);
                if concurrent && captured.len() == 1 {
                    let competitor = competitor.clone();
                    let ident = ident.clone();
                    runtime
                        .block_on(async move {
                            append_fixture_file(&competitor, &ident, "five").await;
                        })
                        .unwrap();
                }
            }),
        );
        // A stale handle from before all four appends still has the same object.
        let request = refresh_request(&key, &table, i64::MAX, batch);
        let id = request.operation_id();
        let reads = warehouse.requests_to("GET", EXPIRY_RACE_TABLE_PATH).len();
        let (outcome, log) = execute_refresh(&executor, &actual, request, context());
        assert_expired(&outcome, ExternalMutationEffect::Applied, expected as u64);
        if !concurrent {
            // Initial All plus the separate latest-state read for reclamation.
            assert_eq!(
                warehouse.requests_to("GET", EXPIRY_RACE_TABLE_PATH).len(),
                reads + 2
            );
        }
        let ExternalMutationOutcome::KnownCommitted {
            receipt, cleanup, ..
        } = outcome
        else {
            unreachable!()
        };
        assert_eq!(cleanup, ExternalMutationFinalization::Complete);
        let mut attempts = vec![];
        if concurrent {
            attempts.push(("updates", Some(2)));
        }
        attempts.push(("updates", Some(expected)));
        log.assert_events(
            id,
            &attempts,
            Some((receipt.summary().cleanup_succeeded as usize, 0)),
        );
        assert_eq!(
            *sends.lock().unwrap(),
            if concurrent {
                vec![2, 3]
            } else {
                vec![expected]
            }
        );
        let after = read_expiry_race_table(&executor, &base, original.identifier());
        for (index, (_, id)) in ids.iter().enumerate() {
            assert_eq!(
                after.metadata().snapshot_by_id(*id).is_none(),
                index < expected
            );
            assert_eq!(retired_list(&original, *id).exists(), index >= expected);
        }
    }
}

#[test]
fn refresh_conflict_rechecks_enabled_and_location_before_trying_again() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    for (property, value, reason, kind) in [
        (
            "novarocks.maintenance.enabled",
            " False ",
            "table_disabled",
            ConnectorMutationFailureKind::Conflict,
        ),
        (
            "write.location-provider.impl",
            "custom.Writer",
            "unsupported_table",
            ConnectorMutationFailureKind::Unsupported,
        ),
        (
            "gc.enabled",
            "false",
            "retention_failed",
            ConnectorMutationFailureKind::Unsupported,
        ),
    ] {
        let ((executor, _warehouse, base, key), conflict) = adapter_with_commit_conflicts();
        let (original, old) = expiry_race_table(&executor, &base);
        let ident = original.identifier().clone();
        let competitor = competing_adapter(&base);
        let runtime = base.runtime.resources().catalog_runtime().clone();
        foreign_properties(
            runtime.clone(),
            competitor.clone(),
            ident.clone(),
            HashMap::from([("novarocks.maintenance.enabled".into(), "true".into())]),
        );
        let sends = Arc::new(AtomicUsize::new(0));
        let recorded = sends.clone();
        let actual = recorded_adapter(
            &base,
            Arc::new(move |_, _| {
                assert_eq!(recorded.fetch_add(1, Ordering::SeqCst), 0);
                foreign_properties(
                    runtime.clone(),
                    competitor.clone(),
                    ident.clone(),
                    HashMap::from([(property.into(), value.into())]),
                );
                conflict.store(true, Ordering::SeqCst);
            }),
        );
        let request = refresh_request(&key, &original, i64::MAX, 1);
        let id = request.operation_id();
        let (outcome, log) = execute_refresh(&executor, &actual, request, context());
        log.assert_events(id, &[("updates", Some(1)), (reason, None)], None);
        let ExternalMutationOutcome::KnownUncommitted {
            failure,
            cleanup: ExternalMutationFinalization::Complete,
        } = outcome
        else {
            panic!("{outcome:?}")
        };
        assert_eq!(failure.kind(), kind);
        assert_eq!(sends.load(Ordering::SeqCst), 1);
        let after = read_expiry_race_table(&executor, &base, original.identifier());
        assert_eq!(after.metadata().snapshots().len(), 2);
        assert!(!after.metadata().properties().contains_key(MARKER_PROPERTY));
        assert!(retired_list(&original, old).is_file());
    }
}

#[test]
fn disabling_after_preparation_does_not_revoke_an_authorized_request() {
    let (executor, warehouse, base, key) = adapter();
    let (original, old) = expiry_race_table(&executor, &base);
    let ident = original.identifier().clone();
    let competitor = competing_adapter(&base);
    let runtime = base.runtime.resources().catalog_runtime().clone();
    let actual = recorded_adapter(
        &base,
        Arc::new(move |_, _| {
            foreign_properties(
                runtime.clone(),
                competitor.clone(),
                ident.clone(),
                HashMap::from([("novarocks.maintenance.enabled".into(), "false".into())]),
            );
        }),
    );
    let request = refresh_request(&key, &original, i64::MAX, 1);
    let reads = warehouse.requests_to("GET", EXPIRY_RACE_TABLE_PATH).len();
    let (outcome, _) = execute_refresh(&executor, &actual, request, context());
    assert_expired(&outcome, ExternalMutationEffect::Applied, 1);
    // Expiry, the competitor's base, then the reclamation base.
    assert_eq!(
        warehouse.requests_to("GET", EXPIRY_RACE_TABLE_PATH).len(),
        reads + 3
    );
    assert!(!retired_list(&original, old).exists());
    let request = refresh_request(&key, &original, i64::MAX, 1);
    let id = request.operation_id();
    let (outcome, log) = execute_refresh(&executor, &base, request, context());
    assert_expired(&outcome, ExternalMutationEffect::NoOp, 0);
    log.assert_events(id, &[("table_disabled", None)], None);
}

#[test]
fn refresh_rejects_a_closed_replacement_before_the_initial_or_retry_decision() {
    use std::sync::atomic::{AtomicBool, Ordering};
    for after_conflict in [false, true] {
        let replaced = Arc::new(AtomicBool::new(false));
        let replacement = Arc::new(Mutex::new(None::<serde_json::Value>));
        let current = replaced.clone();
        let observed = replacement.clone();
        let (executor, warehouse, base, key) = adapter_with_catalog(
            RestTestCatalog::with_interceptor(move |request| {
                if request.method == "GET"
                    && request.path() == EXPIRY_RACE_TABLE_PATH
                    && current.load(Ordering::SeqCst)
                {
                    return Some(Reply::json(200, observed.lock().unwrap().as_ref().unwrap()));
                }
                if is_expiry_race_commit(request) {
                    current.store(true, Ordering::SeqCst);
                    return Some(Reply::json(
                        409,
                        &serde_json::json!({"error":{"code":409,"type":"CommitFailedException","message":"conflict"}}),
                    ));
                }
                None
            }),
        );
        let (original, old) = expiry_race_table(&executor, &base);
        let mut other = serde_json::to_value(original.metadata()).unwrap();
        other["table-uuid"] = uuid::Uuid::now_v7().to_string().into();
        other["properties"]["novarocks.maintenance.enabled"] = "false".into();
        *replacement.lock().unwrap() = Some(
            serde_json::json!({"metadata":other,"metadata-location":original.metadata_location().unwrap()}),
        );
        replaced.store(!after_conflict, Ordering::SeqCst);
        let request = refresh_request(&key, &original, i64::MAX, 1);
        let id = request.operation_id();
        let reads = warehouse.requests_to("GET", EXPIRY_RACE_TABLE_PATH).len();
        let posts = warehouse.requests_to("POST", EXPIRY_RACE_TABLE_PATH).len();
        let (outcome, log) = execute_refresh(&executor, &base, request, context());
        assert!(matches!(
            outcome,
            ExternalMutationOutcome::KnownUncommitted {
                cleanup: ExternalMutationFinalization::Complete,
                ..
            }
        ));
        let mut events = vec![];
        if after_conflict {
            events.push(("updates", Some(1)));
        }
        events.push(("object_mismatch", None));
        log.assert_events(id, &events, None);
        assert_eq!(
            warehouse.requests_to("GET", EXPIRY_RACE_TABLE_PATH).len(),
            reads + events.len()
        );
        assert_eq!(
            warehouse.requests_to("POST", EXPIRY_RACE_TABLE_PATH).len(),
            posts + usize::from(after_conflict)
        );
        assert!(retired_list(&original, old).is_file());
    }
}

#[test]
fn refresh_unknown_is_reconciled_once_before_retired_files_can_be_deleted() {
    use std::sync::atomic::{AtomicBool, Ordering};
    for proof in ["confirmed", "blocked", "missing_marker", "failed_audit"] {
        let sent = Arc::new(AtomicBool::new(false));
        let dispatched = sent.clone();
        let old_metadata = Arc::new(Mutex::new(None::<std::path::PathBuf>));
        let evict = old_metadata.clone();
        let (executor, warehouse, base, key) =
            adapter_with_catalog(RestTestCatalog::with_interceptor(move |request| {
                if request.method == "GET"
                    && request.path() == EXPIRY_RACE_TABLE_PATH
                    && dispatched.load(Ordering::SeqCst)
                {
                    if proof == "blocked" {
                        return Some(Reply::status(403));
                    }
                    if let Some(path) = evict.lock().unwrap().take() {
                        // The catalog already advanced, so its new pointer is readable.
                        std::fs::remove_file(path).unwrap();
                    }
                }
                None
            }));
        let (original, old) = expiry_race_table(&executor, &base);
        let path = retired_list(&original, old);
        let recorded = sent.clone();
        let recorder: TableMaintenanceRecorder = Arc::new(move |_, _| {
            assert!(
                !recorded.swap(true, Ordering::SeqCst),
                "an unknown publication must not be replayed"
            );
        });
        let catalog = Arc::clone(base.runtime.novarocks_catalog());
        let owner = if proof == "missing_marker" {
            crate::catalog::admission_test_support::all_admitted_recording_with_snapshot_trace_and_send_fault(
                catalog,recorder,Arc::default(),Arc::new(Mutex::new(Some(crate::iceberg::ErrorKind::Unexpected))))
        } else {
            crate::catalog::admission_test_support::all_admitted_recording_with_lost_reply(
                catalog, recorder,
            )
        };
        let runtime = IcebergMetadataContext::with_catalog_for_test(
            base.runtime.control_state().clone(),
            base.runtime.resources().clone(),
            owner,
        );
        let actual =
            IcebergMetadataMaintenanceAdapter::new(key.clone(), Arc::new(runtime)).unwrap();
        let request = refresh_request(&key, &original, i64::MAX, 1);
        let id = request.operation_id();
        if proof == "failed_audit" {
            let previous =
                novarocks_fs::FsLocation::parse(original.metadata_location().unwrap()).unwrap();
            *old_metadata.lock().unwrap() = Some(previous.path().into());
        }
        let reads = warehouse.requests_to("GET", EXPIRY_RACE_TABLE_PATH).len();
        let (outcome, log) = execute_refresh(&executor, &actual, request, context());
        assert!(sent.load(Ordering::SeqCst));
        let event = [("updates", Some(1))];
        match proof {
            "confirmed" => {
                assert_expired(&outcome, ExternalMutationEffect::Applied, 1);
                assert!(!path.exists());
                log.assert_events(id, &event, Some((1, 0)));
            }
            "failed_audit" => {
                assert_expired(&outcome, ExternalMutationEffect::Applied, 1);
                assert!(matches!(
                    outcome,
                    ExternalMutationOutcome::KnownCommitted {
                        cleanup: ExternalMutationFinalization::Failed(_),
                        ..
                    }
                ));
                assert!(path.is_file());
                log.assert_events(id, &event, Some((0, 0)));
            }
            _ => {
                assert!(
                    matches!(outcome, ExternalMutationOutcome::CommitUnknown { .. }),
                    "{outcome:?}"
                );
                assert!(path.is_file());
                log.assert_events(id, &event, None);
            }
        }
        let expected = if matches!(proof, "confirmed" | "failed_audit") {
            3
        } else {
            2
        };
        assert_eq!(
            warehouse.requests_to("GET", EXPIRY_RACE_TABLE_PATH).len(),
            reads + expected
        );
    }
}

#[test]
fn refresh_each_file_batch_needs_the_statement_even_after_the_commit() {
    use crate::catalog::publication_send::test_authority::Gate;
    for before_send in [false, true] {
        let (executor, warehouse, base, key) = adapter();
        let (original, _) = expiry_race_table(&executor, &base);
        append_local_file(&executor, &base, original.identifier(), "third");
        let paths = original
            .metadata()
            .snapshots()
            .map(|snapshot| retired_list(&original, snapshot.snapshot_id()))
            .collect::<Vec<_>>();
        let gate = Gate::default();
        if before_send {
            gate.close();
        } else {
            gate.close_after_confirmation();
        }
        let context = context().with_statement_publication(Some(Arc::new(gate.clone())));
        let request = refresh_request(&key, &original, i64::MAX, 2);
        let id = request.operation_id();
        let posts = warehouse.requests_to("POST", EXPIRY_RACE_TABLE_PATH).len();
        let (outcome, log) = execute_refresh(&executor, &base, request, context);
        if before_send {
            assert!(
                matches!(
                    outcome,
                    ExternalMutationOutcome::KnownUncommitted {
                        cleanup: ExternalMutationFinalization::Complete,
                        ..
                    }
                ),
                "{outcome:?}"
            );
            log.assert_events(id, &[("updates", Some(2))], None);
            assert_eq!(gate.counts(), (0, 0));
        } else {
            assert_expired(&outcome, ExternalMutationEffect::Applied, 2);
            assert!(matches!(
                outcome,
                ExternalMutationOutcome::KnownCommitted {
                    cleanup: ExternalMutationFinalization::Failed(_),
                    ..
                }
            ));
            log.assert_events(id, &[("updates", Some(2))], Some((1, 0)));
            assert_eq!(gate.counts(), (2, 2));
        }
        assert_eq!(
            warehouse.requests_to("POST", EXPIRY_RACE_TABLE_PATH).len(),
            posts + usize::from(!before_send)
        );
        assert_eq!(
            paths.iter().filter(|path| path.exists()).count(),
            if before_send { 2 } else { 1 }
        );
    }
}

// External Iceberg writers may retain disconnected history and set per-ref
// policies. Register the exact graph so no wall-clock sleeps or SDK defaults
// can change the candidate set.
fn historical_graph(
    executor: &tokio::runtime::Runtime,
    warehouse: &RestTestCatalog,
    nodes: &[(i64, Option<i64>, i64)],
    refs: Vec<(&str, i64, crate::iceberg::spec::SnapshotRetention)>,
    publication: bool,
) -> crate::iceberg::table::Table {
    use crate::document_storage::keyed::{envelope, keys, record};
    use crate::iceberg::spec::{
        ManifestListWriter, Operation, Snapshot, SnapshotReference, Summary, TableMetadata,
    };
    use novarocks_connector_api::connector::{
        ConnectorDocumentVersion, ConnectorSnapshotRecord, MV_RESULT_DOCUMENT_OWNER,
    };
    executor.block_on(async {
        let mut raw = serde_json::to_value(
            crate::commit::write_stack::test_support::staged_table_metadata().as_ref(),
        )
        .unwrap();
        raw["location"] = format!("{}/historical", warehouse.warehouse()).into();
        raw["last-updated-ms"] = 0.into();
        let empty: TableMetadata = serde_json::from_value(raw).unwrap();
        let mut builder = empty.into_builder(None);
        let io = crate::iceberg::io::FileIO::new_with_fs();
        for (ordinal, &(id, parent, time)) in nodes.iter().enumerate() {
            let sequence = ordinal as i64 + 1;
            let list = format!("{}/historical/list-{id}.avro", warehouse.warehouse());
            let writer = ManifestListWriter::v2(
                io.new_output(&list).unwrap().writer().await.unwrap(),
                id,
                parent,
                sequence,
            );
            writer.close().await.unwrap();
            let mut properties = HashMap::new();
            if publication && id == 1 {
                let owner = MV_RESULT_DOCUMENT_OWNER;
                let version = ConnectorDocumentVersion::try_new(
                    owner,
                    "binding",
                    novarocks_connector_types::ConnectorDocumentFormat::try_new(
                        owner, "binding", 1,
                    )
                    .unwrap(),
                    vec![],
                    Bytes::from_static(b"original binding"),
                )
                .unwrap();
                let record = ConnectorSnapshotRecord {
                    owner: owner.into(),
                    name: "publication".into(),
                    binding: Some(version.identity()),
                    payload: Bytes::from_static(b"publication"),
                };
                builder = builder
                    .set_properties(HashMap::from([
                        (
                            keys::version_key(version.identity()),
                            envelope::encode_version(&version).unwrap(),
                        ),
                        (keys::root_key(owner), version.identity().to_hex()),
                    ]))
                    .unwrap();
                properties.insert(
                    keys::record_key(owner, "publication"),
                    record::encode_record(&record).unwrap(),
                );
                properties.insert(
                    crate::document_storage::refresh_state::SUMMARY_KEY.into(),
                    r#"{"view-uuid":"00000000-0000-0000-0000-0000000000ff","view-version-id":1,"refresh-start-timestamp-ms":1,"source-states":[]}"#
                        .into(),
                );
            }
            let snapshot = Snapshot::builder()
                .with_snapshot_id(id)
                .with_parent_snapshot_id(parent)
                .with_timestamp_ms(time)
                .with_sequence_number(sequence)
                .with_schema_id(0)
                .with_manifest_list(list)
                .with_summary(Summary {
                    operation: if publication && id == 2 {
                        Operation::Replace
                    } else {
                        Operation::Append
                    },
                    additional_properties: properties,
                })
                .build();
            builder = builder.add_snapshot(snapshot).unwrap();
        }
        for (name, id, retention) in refs {
            builder = builder
                .set_ref(name, SnapshotReference::new(id, retention))
                .unwrap();
        }
        let metadata = builder.build().unwrap().metadata;
        warehouse
            .register_external_table(
                &crate::iceberg::TableIdent::from_strs(["maintenance_test", "t"]).unwrap(),
                &metadata,
            )
            .await
    })
}

#[test]
fn refresh_short_circuits_before_aging_refs_even_at_the_oldest_timestamp() {
    use crate::iceberg::spec::SnapshotRetention;
    let (executor, warehouse, base, key) = adapter();
    let table = historical_graph(
        &executor,
        &warehouse,
        &[
            (1, None, 1000),
            (2, Some(1), 2000),
            (3, Some(2), 3000),
            (4, Some(1), 4000),
            (5, None, 9500),
            (6, None, 1500),
        ],
        vec![
            (
                "main",
                3,
                SnapshotRetention::branch(Some(1), Some(7500), Some(1)),
            ),
            (
                "stable_tag",
                4,
                SnapshotRetention::Tag {
                    max_ref_age_ms: Some(9000),
                },
            ),
            (
                "expired_tag",
                6,
                SnapshotRetention::Tag {
                    max_ref_age_ms: Some(3),
                },
            ),
        ],
        false,
    );
    let generic =
        RetentionPlan::compute_execute(table.metadata(), 10000, 500, 1, Default::default())
            .unwrap();
    assert_eq!(
        generic
            .removed_snapshots
            .iter()
            .map(|s| s.snapshot_id())
            .collect::<Vec<_>>(),
        [1, 2]
    );
    assert!(generic.removed_refs.contains("expired_tag"));
    for cutoff in [500, 1000] {
        let reads = warehouse.requests_to("GET", EXPIRY_RACE_TABLE_PATH).len();
        let request = refresh_request(&key, &table, cutoff, 200);
        let id = request.operation_id();
        let (outcome, log) = execute_refresh(&executor, &base, request, context());
        assert_expired(&outcome, ExternalMutationEffect::NoOp, 0);
        log.assert_events(id, &[("no_candidates", None)], None);
        assert_eq!(
            warehouse.requests_to("GET", EXPIRY_RACE_TABLE_PATH).len(),
            reads + 1
        );
        assert!(
            warehouse
                .requests_to("POST", EXPIRY_RACE_TABLE_PATH)
                .is_empty()
        );
        assert!(retired_list(&table, 1).is_file());
    }
}

#[test]
fn refresh_can_commit_a_tag_removal_without_reclaiming_files() {
    use crate::iceberg::spec::SnapshotRetention;
    let (executor, warehouse, base, key) = adapter();
    let table = historical_graph(
        &executor,
        &warehouse,
        &[(1, None, 1000)],
        vec![
            ("main", 1, SnapshotRetention::branch(None, None, None)),
            (
                "expired",
                1,
                SnapshotRetention::Tag {
                    max_ref_age_ms: Some(1),
                },
            ),
        ],
        false,
    );
    for (reason, effect) in [
        ("updates", ExternalMutationEffect::Applied),
        ("no_updates", ExternalMutationEffect::NoOp),
    ] {
        let request = refresh_request(&key, &table, 1001, 200);
        let id = request.operation_id();
        let reads = warehouse.requests_to("GET", EXPIRY_RACE_TABLE_PATH).len();
        let (outcome, log) = execute_refresh(&executor, &base, request, context());
        assert_expired(&outcome, effect, 0);
        log.assert_events(id, &[(reason, Some(0))], None);
        assert_eq!(
            warehouse.requests_to("GET", EXPIRY_RACE_TABLE_PATH).len(),
            reads + 1
        );
        assert_eq!(
            warehouse.requests_to("POST", EXPIRY_RACE_TABLE_PATH).len(),
            1
        );
        let after = read_expiry_race_table(&executor, &base, table.identifier());
        assert!(!after.metadata().refs().contains_key("expired"));
        assert!(after.metadata().properties().contains_key(MARKER_PROPERTY));
        assert!(retired_list(&table, 1).is_file());
    }
}

#[test]
fn only_manual_result_maintenance_protects_the_publication_behind_a_replace() {
    let (executor, warehouse, base, key) = adapter();
    let table = historical_graph(
        &executor,
        &warehouse,
        &[(1, None, 1000), (2, Some(1), 2000)],
        vec![(
            "main",
            2,
            crate::iceberg::spec::SnapshotRetention::branch(None, None, None),
        )],
        true,
    );
    let refresh = refresh_request(&key, &table, i64::MAX, 200);
    let target = refresh.operation().mv_target().unwrap().clone();
    let manual = explicit_expiry_request(&key, false);
    let request = ConnectorMetadataMaintenancePlanningRequest::try_new(
        manual.operation_id(),
        key.clone(),
        manual
            .operation()
            .clone()
            .try_with_mv_target(target)
            .unwrap(),
        context(),
    )
    .unwrap();
    let (outcome, _) = execute_refresh(&executor, &base, request, context());
    assert_expired(&outcome, ExternalMutationEffect::NoOp, 0);
    assert!(
        warehouse
            .requests_to("POST", EXPIRY_RACE_TABLE_PATH)
            .is_empty()
    );
    assert!(retired_list(&table, 1).is_file());
    let id = refresh.operation_id();
    let (outcome, log) = execute_refresh(&executor, &base, refresh, context());
    assert_expired(&outcome, ExternalMutationEffect::Applied, 1);
    log.assert_events(id, &[("updates", Some(1))], Some((1, 0)));
    let after = read_expiry_race_table(&executor, &base, table.identifier());
    assert_eq!(after.metadata().current_snapshot_id(), Some(2));
    assert!(after.metadata().snapshot_by_id(1).is_none());
    assert!(!retired_list(&table, 1).exists());
}

#[test]
fn refresh_reclamation_distinguishes_a_missing_report_from_a_failed_delete() {
    use novarocks_connector_api::connector::{
        ConnectorPublicationAuthority, ConnectorPublicationOperation,
    };
    use novarocks_connector_types::LakePublicationDisposition;

    struct ObstructDelete {
        gate: crate::catalog::publication_send::test_authority::Gate,
        path: std::path::PathBuf,
    }
    impl ConnectorPublicationAuthority for ObstructDelete {
        fn operation(&self) -> Option<Arc<dyn ConnectorPublicationOperation>> {
            let operation = self.gate.operation()?;
            if self.gate.counts().0 == 2 {
                // The retired list was readable for reachability. Make only
                // the actual local deletion fail, after grouping is complete.
                std::fs::remove_file(&self.path).unwrap();
                std::fs::create_dir(&self.path).unwrap();
                std::fs::write(self.path.join("child"), b"keep").unwrap();
            }
            Some(operation)
        }
    }
    let (executor, _warehouse, base, key) = adapter();
    let (table, old) = expiry_race_table(&executor, &base);
    let authority = Arc::new(ObstructDelete {
        gate: Default::default(),
        path: retired_list(&table, old),
    });
    let request = refresh_request(&key, &table, i64::MAX, 200);
    let id = request.operation_id();
    let (outcome, log) = execute_refresh(
        &executor,
        &base,
        request,
        context().with_statement_publication(Some(authority.clone())),
    );
    assert_expired(&outcome, ExternalMutationEffect::Applied, 1);
    assert!(matches!(
        outcome,
        ExternalMutationOutcome::KnownCommitted {
            cleanup: ExternalMutationFinalization::Failed(_),
            ..
        }
    ));
    log.assert_events(id, &[("updates", Some(1))], Some((0, 1)));
    assert_eq!(
        authority.gate.facts().0,
        Some(LakePublicationDisposition::CommitUnknown)
    );
    assert!(authority.path.join("child").is_file());

    let absent = RefreshLog::default();
    tracing::subscriber::with_default(absent.clone(), || {
        RefreshAttempt {
            operation: id,
            attempt: 1,
        }
        .reclaimed(None)
    });
    let events = absent.0.lock().unwrap();
    assert_eq!(events[0].1["deleted_files"], "");
    assert_eq!(events[0].1["failed_files"], "");
}

#[test]
fn refresh_skips_only_the_sql_minimum_and_keeps_an_exhausted_conflict() {
    use novarocks_connector_api::connector::ConnectorExpireSnapshotsExecute;
    use novarocks_connector_types::{ConnectorMaintenanceDuration, ConnectorMaintenanceRetention};
    let ((executor, warehouse, base, key), conflict) = adapter_with_commit_conflicts();
    let (table, old) = expiry_race_table(&executor, &base);
    let cutoff = now_ms().unwrap();
    let manual = local_planning_request(&key, true);
    let request = ConnectorMetadataMaintenancePlanningRequest::try_new(
        manual.operation_id(),
        key.clone(),
        ConnectorMetadataMaintenanceOperation::expire_snapshots(
            manual.operation().table().clone(),
            cutoff,
            Some(1),
            ConnectorExpireSnapshotsExecute {
                retention: ConnectorMaintenanceRetention {
                    requested: ConnectorMaintenanceDuration::parse("0s").unwrap(),
                    session_minimum: None,
                },
                clean_expired_metadata: false,
            },
        )
        .unwrap(),
        context(),
    )
    .unwrap();
    let error = executor
        .block_on(base.plan_maintenance(request))
        .err()
        .unwrap();
    assert!(error.message().contains("shorter than the minimum"));
    foreign_properties(
        base.runtime.resources().catalog_runtime().clone(),
        competing_adapter(&base),
        table.identifier().clone(),
        HashMap::from([("commit.retry.num-retries".into(), "0".into())]),
    );
    let posts = warehouse.requests_to("POST", EXPIRY_RACE_TABLE_PATH).len();
    conflict.store(true, std::sync::atomic::Ordering::SeqCst);
    let request = refresh_request(&key, &table, i64::MAX, 200);
    let id = request.operation_id();
    let (outcome, log) = execute_refresh(&executor, &base, request, context());
    let ExternalMutationOutcome::KnownUncommitted {
        failure,
        cleanup: ExternalMutationFinalization::Complete,
    } = outcome
    else {
        panic!("{outcome:?}")
    };
    assert_eq!(failure.kind(), ConnectorMutationFailureKind::Conflict);
    log.assert_events(id, &[("updates", Some(1))], None);
    assert_eq!(
        warehouse.requests_to("POST", EXPIRY_RACE_TABLE_PATH).len(),
        posts + 1
    );
    assert!(retired_list(&table, old).is_file());
}
