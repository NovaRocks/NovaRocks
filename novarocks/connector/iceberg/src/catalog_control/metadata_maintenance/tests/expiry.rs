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
fn committed_expiry_keeps_cleanup_failure_and_replays_without_republishing() {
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
        novarocks_connector_api::connector::ConnectorMetadataCleanupResponsibility::Retained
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
    assert_eq!(executor.block_on(lease.execute(execute())).unwrap(), first);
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
            .stage(&crate::commit::filter_delete::FilterDeletePreparer::for_full_refresh())
            .await
            .unwrap();
        engine
            .stage(&crate::commit::fast_append::FullRefreshAppendFixture(None))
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
        assert_eq!(
            operations,
            [
                crate::iceberg::spec::Operation::Delete,
                crate::iceberg::spec::Operation::Append
            ]
        );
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
    assert_eq!(target.metadata().snapshots().len(), 3);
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
                    ConnectorMetadataMaintenanceOperation::expire_table_versions(
                        handle,
                        Some(i64::MAX),
                        Some(1),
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

#[test]
fn expire_conflict_reloads_policy_without_accumulating_old_candidates_or_changing_fixed_intent() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    let ((executor, _warehouse, base, key), conflict) = adapter_with_commit_conflicts();
    let table = create_local_table(&executor, &base);
    append_local_file(&executor, &base, table.identifier(), "first");
    append_local_file(&executor, &base, table.identifier(), "second");
    let source_uuid = table.metadata().uuid();
    let calls = Arc::new(AtomicUsize::new(0));
    let seen = calls.clone();
    let catalog = competing_adapter(&base);
    let runtime = base.runtime.resources().catalog_runtime().clone();
    let ident = table.identifier().clone();
    let adapter = recorded_adapter(
        &base,
        Arc::new(move |requirements, updates| {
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
                vec![source_uuid]
            );
            assert!(updates.iter().any(|update|matches!(update,crate::iceberg::TableUpdate::RemoveSnapshots{snapshot_ids} if snapshot_ids.len()==1)));
            assert_eq!(seen.fetch_add(1, Ordering::SeqCst), 0);
            foreign_properties(
                runtime.clone(),
                catalog.clone(),
                ident.clone(),
                HashMap::from([("history.expire.min-snapshots-to-keep".into(), "3".into())]),
            );
            conflict.store(true, Ordering::SeqCst);
        }),
    );
    let lease = real_maintenance_lease(adapter);
    let mut request = local_planning_request(&key, true);
    // Use table defaults so the confirmed-conflict retry observes the new
    // min-keep policy instead of a caller override.
    request = ConnectorMetadataMaintenancePlanningRequest::try_new(
        request.operation_id(),
        key.clone(),
        ConnectorMetadataMaintenanceOperation::expire_table_versions(
            request.operation().table().clone(),
            Some(i64::MAX),
            None,
        )
        .unwrap(),
        context(),
    )
    .unwrap();
    let plan = executor.block_on(lease.plan_maintenance(request)).unwrap();
    let payload = plan.connector_payload().clone();
    let intent = plan.intent_digest();
    let outcome = executor
        .block_on(lease.execute(
            ConnectorMetadataMaintenanceExecuteRequest::try_new(plan.clone(), context()).unwrap(),
        ))
        .unwrap();
    let ExternalMutationOutcome::KnownCommitted {
        effect, receipt, ..
    } = outcome
    else {
        panic!("fresh policy should produce a real no-op")
    };
    assert_eq!(effect, ExternalMutationEffect::NoOp);
    assert_eq!(receipt.summary().affected_versions, 0);
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    let attempt: serde_json::Value = serde_json::from_slice(receipt.connector_payload()).unwrap();
    assert_eq!(attempt["attempt_ordinal"], 1);
    assert_eq!(plan.connector_payload(), &payload);
    assert_eq!(plan.intent_digest(), intent);
    assert_eq!(receipt.plan_digest(), plan.plan_digest());
    assert_eq!(receipt.intent_digest(), intent);
    let loaded = executor.block_on(
        crate::catalog::admission_test_support::load_static_fixture_table(
            &base.runtime,
            table.identifier(),
        ),
    );
    assert_eq!(loaded.metadata().snapshots().len(), 2);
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
        RequestShape::MetadataOnly,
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
        CatalogOperation::AlterSchema,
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
    use std::sync::atomic::{AtomicUsize, Ordering};
    let (executor, _warehouse, base, key) = adapter();
    let table = create_local_table(&executor, &base);
    append_local_file(&executor, &base, table.identifier(), "retained");
    executor.block_on(seed_expiry_dictionaries(&base, table.identifier()));
    let calls = Arc::new(AtomicUsize::new(0));
    let counted = calls.clone();
    let owner = crate::catalog::admission_test_support::all_admitted_recording_with_lost_reply(
        Arc::clone(base.runtime.novarocks_catalog()),
        Arc::new(move |_, _| {
            counted.fetch_add(1, Ordering::SeqCst);
        }),
    );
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
    let ExternalMutationOutcome::CommitUnknown { evidence, failure } =
        executor.block_on(lease.execute(request())).unwrap()
    else {
        panic!("a lost reply preserves the original dictionary-only Unknown")
    };
    assert!(
        failure
            .connector_source()
            .unwrap()
            .public_failure_detail()
            .unwrap()
            .starts_with("Failed to commit during expire_snapshots: [CommitUnknown]",)
    );
    let (journal, entry) = PublicationJournal::<MaintenancePublication>::from_evidence(&evidence)
        .unwrap()
        .unwrap();
    let descriptor = journal.entry_descriptor(entry).unwrap();
    let after = executor.block_on(
        crate::catalog::admission_test_support::load_static_fixture_table(
            &base.runtime,
            table.identifier(),
        ),
    );
    let mut raw = serde_json::to_value(after.metadata()).unwrap();
    assert!(after.metadata().schema_by_id(1).is_none());
    assert!(after.metadata().partition_spec_by_id(1).is_none());
    raw["properties"]
        .as_object_mut()
        .unwrap()
        .remove(MARKER_PROPERTY)
        .unwrap();
    let without_marker = serde_json::from_value(raw).unwrap();
    assert!(
        descriptor
            .attribution
            .observe_table_metadata(&without_marker)
            .is_none()
    );
    let outcome = executor.block_on(lease.execute(request())).unwrap();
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
    let outcome =
        executor
            .block_on(lease.execute(
                ConnectorMetadataMaintenanceExecuteRequest::try_new(plan, context()).unwrap(),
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
