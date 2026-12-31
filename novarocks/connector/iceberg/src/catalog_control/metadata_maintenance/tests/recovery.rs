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

fn recovery_request(
    executor: &tokio::runtime::Runtime,
    base: &IcebergMetadataMaintenanceAdapter,
    id: Option<i64>,
) -> ConnectorMetadataMaintenancePlanningRequest {
    use novarocks_connector_api::connector::{
        ConnectorMetadata, ConnectorTableObjectCaptureRequest, ConnectorTableResolution,
    };
    let metadata = crate::metadata::IcebergMetadata::new(
        base.descriptor.clone(),
        base.key.incarnation,
        Arc::clone(&base.runtime),
    );
    let table = executor
        .block_on(
            metadata.capture_table_object_binding_async(ConnectorTableObjectCaptureRequest {
                table: expiry_race_table_identity(&expiry_race_ref_session(base)),
                resolution: ConnectorTableResolution::StrictBaseTable,
                selector: novarocks_connector_types::ConnectorTableObjectSelector::Current,
                context: context(),
            }),
        )
        .unwrap()
        .metadata
        .table;
    let operation = match id {
        Some(snapshot_id) => {
            ConnectorMetadataMaintenanceOperation::SetCurrentSnapshot { table, snapshot_id }
        }
        None => ConnectorMetadataMaintenanceOperation::RemoveTableStatistics { table },
    };
    ConnectorMetadataMaintenancePlanningRequest::try_new(
        novarocks_connector_types::testkit::connector_mutation_operation_id(),
        base.key.clone(),
        operation,
        context(),
    )
    .unwrap()
}

#[test]
fn rollback_rechecks_main_after_a_concurrent_append_without_changing_the_destination() {
    let (intercept, held) = hold_request(|r| {
        r.method == "POST"
            && r.path() == EXPIRY_RACE_TABLE_PATH
            && matches!(expiry_race_request(r).updates.as_slice(),[TableUpdate::SetSnapshotRef{ref_name,..}] if ref_name=="main")
    });
    let (executor, warehouse, base, _) =
        adapter_with_catalog(RestTestCatalog::with_interceptor(intercept));
    let (before, a) = expiry_race_table(&executor, &base);
    let b = before.metadata().current_snapshot_id().unwrap();
    let lease = expiry_race_maintenance_session(&base);
    let plan = executor
        .block_on(lease.plan_maintenance(recovery_request(&executor, &base, Some(a))))
        .unwrap();
    let execute =
        ConnectorMetadataMaintenanceExecuteRequest::try_new(plan.clone(), context()).unwrap();
    let offset = warehouse.requests_to("POST", EXPIRY_RACE_TABLE_PATH).len();
    let (c, result) = std::thread::scope(|scope| {
        let mut held = held;
        let change = scope.spawn(|| executor.block_on(lease.execute(execute)).unwrap());
        executor.block_on(held.reached());
        append_local_file(&executor, &base, before.identifier(), "concurrent");
        let c = read_expiry_race_table(&executor, &base, before.identifier())
            .metadata()
            .current_snapshot_id()
            .unwrap();
        held.release();
        (c, change.join().unwrap())
    });
    assert_ne!(b, c);
    let ExternalMutationOutcome::KnownCommitted {
        effect: ExternalMutationEffect::Applied,
        receipt,
        ..
    } = result
    else {
        panic!("rollback failed: {result:?}")
    };
    let evidence: IcebergMetadataMaintenanceReceiptV1 =
        serde_json::from_slice(receipt.connector_payload()).unwrap();
    assert_eq!(evidence.attempt_ordinal, 1);
    assert_eq!(evidence.base_snapshot_id, Some(c));
    assert_eq!(evidence.snapshot_id, Some(a));
    let posts = warehouse.requests_to("POST", EXPIRY_RACE_TABLE_PATH);
    let [first, _, second] = &posts[offset..] else {
        panic!("expected one conflict, append and retry")
    };
    for (post, head) in [(first, b), (second, c)] {
        let commit = expiry_race_request(post);
        assert!(commit.requirements.contains(&TableRequirement::UuidMatch {
            uuid: before.metadata().uuid()
        }));
        assert!(
            commit
                .requirements
                .contains(&ref_requirement("main", Some(head)))
        );
        assert!(
            matches!(commit.updates.as_slice(),[TableUpdate::SetSnapshotRef{ref_name,reference}] if ref_name=="main" && reference.snapshot_id==a && reference.retention==before.metadata().refs()["main"].retention)
        );
    }
    let after = read_expiry_race_table(&executor, &base, before.identifier());
    assert_eq!(after.metadata().current_snapshot_id(), Some(a));
    assert_eq!(after.metadata().snapshots().len(), 3);
    assert!(after.metadata().snapshot_by_id(c).is_some());
}

fn fixture_stats(id: i64, name: &str) -> TableUpdate {
    TableUpdate::SetStatistics {
        statistics: crate::iceberg::spec::StatisticsFile {
            snapshot_id: id,
            statistics_path: format!("file:///stats/{name}.puffin"),
            file_size_in_bytes: 1,
            file_footer_size_in_bytes: 1,
            key_metadata: None,
            blob_metadata: vec![],
        },
    }
}

#[test]
fn statistics_removal_lists_again_after_conflict_and_leaves_partition_statistics() {
    use std::sync::atomic::{AtomicBool, Ordering};
    let (intercept, held) = hold_request(|_| true);
    let armed = AtomicBool::new(true);
    let (executor, warehouse, base, _) = adapter_with_catalog(RestTestCatalog::with_interceptor(
        move |r| {
            if r.method == "POST"
                && r.path() == EXPIRY_RACE_TABLE_PATH
                && expiry_race_request(r)
                    .updates
                    .iter()
                    .any(|u| matches!(u, TableUpdate::RemoveStatistics { .. }))
                && armed.swap(false, Ordering::SeqCst)
            {
                intercept(r);
                return Some(Reply::json(
                    409,
                    &serde_json::json!({"error":{"code":409,"type":"CommitFailedException","message":"concurrent statistics update"}}),
                ));
            }
            None
        },
    ));
    let (before, a) = expiry_race_table(&executor, &base);
    let b = before.metadata().current_snapshot_id().unwrap();
    executor.block_on(publish_expiry_fixture_updates(
        &base,
        before.identifier(),
        vec![
            fixture_stats(a, "a"),
            TableUpdate::SetPartitionStatistics {
                partition_statistics: crate::iceberg::spec::PartitionStatisticsFile {
                    snapshot_id: b,
                    statistics_path: "file:///stats/partition.puffin".into(),
                    file_size_in_bytes: 1,
                },
            },
        ],
    ));
    let lease = expiry_race_maintenance_session(&base);
    let plan = executor
        .block_on(lease.plan_maintenance(recovery_request(&executor, &base, None)))
        .unwrap();
    let offset = warehouse.requests_to("POST", EXPIRY_RACE_TABLE_PATH).len();
    let result = std::thread::scope(|scope| {
        let mut held = held;
        let change = scope.spawn(|| {
            executor
                .block_on(lease.execute(
                    ConnectorMetadataMaintenanceExecuteRequest::try_new(plan, context()).unwrap(),
                ))
                .unwrap()
        });
        executor.block_on(held.reached());
        executor.block_on(publish_expiry_fixture_updates(
            &base,
            before.identifier(),
            vec![fixture_stats(a, "new-a"), fixture_stats(b, "b")],
        ));
        held.release();
        change.join().unwrap()
    });
    let ExternalMutationOutcome::KnownCommitted {
        effect: ExternalMutationEffect::Applied,
        receipt,
        ..
    } = result
    else {
        panic!("statistics removal failed: {result:?}")
    };
    assert_eq!(receipt.summary().removed_statistics_count, Some(2));
    let posts = warehouse.requests_to("POST", EXPIRY_RACE_TABLE_PATH);
    let [first, _, second] = &posts[offset..] else {
        panic!("expected a conflict, replacement and retry")
    };
    assert_eq!(
        expiry_race_request(first).updates,
        vec![TableUpdate::RemoveStatistics { snapshot_id: a }]
    );
    {
        let commit = expiry_race_request(second);
        assert_eq!(
            commit.requirements,
            vec![TableRequirement::UuidMatch {
                uuid: before.metadata().uuid()
            }]
        );
        assert_eq!(commit.updates.len(), 2);
        for id in [a, b] {
            assert!(
                commit
                    .updates
                    .contains(&TableUpdate::RemoveStatistics { snapshot_id: id })
            );
        }
    }
    let after = read_expiry_race_table(&executor, &base, before.identifier());
    assert_eq!(after.metadata().current_snapshot_id(), Some(b));
    assert_eq!(after.metadata().statistics_iter().count(), 0);
    assert_eq!(after.metadata().partition_statistics_iter().count(), 1);
    assert_eq!(after.metadata().snapshots().len(), 2);
}

#[test]
fn a_lost_rollback_or_statistics_response_cannot_be_proved_by_the_end_state() {
    for rollback in [true, false] {
        let (executor, warehouse, base, key) = adapter();
        let (before, a) = expiry_race_table(&executor, &base);
        if !rollback {
            executor.block_on(publish_expiry_fixture_updates(
                &base,
                before.identifier(),
                vec![fixture_stats(a, "a")],
            ));
        }
        let catalog =
            crate::catalog::admission_test_support::all_admitted_recording_with_lost_reply(
                Arc::clone(base.runtime.novarocks_catalog()),
                Arc::new(|_, _| {}),
            );
        let runtime = IcebergMetadataContext::with_catalog_for_test(
            base.runtime.control_state().clone(),
            base.runtime.resources().clone(),
            catalog,
        );
        let lease = real_maintenance_lease(
            IcebergMetadataMaintenanceAdapter::new(key, Arc::new(runtime)).unwrap(),
        );
        let plan = executor
            .block_on(lease.plan_maintenance(recovery_request(
                &executor,
                &base,
                rollback.then_some(a),
            )))
            .unwrap();
        let posts = warehouse.requests_to("POST", EXPIRY_RACE_TABLE_PATH).len();
        let outcome = executor
            .block_on(lease.execute(
                ConnectorMetadataMaintenanceExecuteRequest::try_new(plan, context()).unwrap(),
            ))
            .unwrap();
        assert!(
            matches!(outcome, ExternalMutationOutcome::CommitUnknown { .. }),
            "{outcome:?}"
        );
        let after = read_expiry_race_table(&executor, &base, before.identifier());
        if rollback {
            assert_eq!(after.metadata().current_snapshot_id(), Some(a));
        } else {
            assert_eq!(after.metadata().statistics_iter().count(), 0);
        }
        assert_eq!(
            warehouse.requests_to("POST", EXPIRY_RACE_TABLE_PATH).len(),
            posts + 1
        );
    }
}

#[test]
fn recovery_does_not_follow_a_name_to_another_uuid_during_planning() {
    let replacement = Arc::new(Mutex::new(None::<serde_json::Value>));
    let copy = replacement.clone();
    let (executor, warehouse, base, _) =
        adapter_with_catalog(RestTestCatalog::with_interceptor(move |r| {
            if r.method == "GET" && r.path() == EXPIRY_RACE_TABLE_PATH {
                return copy.lock().unwrap().as_ref().map(|v| Reply::json(200, v));
            }
            None
        }));
    let (before, a) = expiry_race_table(&executor, &base);
    let requests = [Some(a), None].map(|id| recovery_request(&executor, &base, id));
    let mut other = serde_json::to_value(before.metadata()).unwrap();
    other["table-uuid"] = uuid::Uuid::now_v7().to_string().into();
    *replacement.lock().unwrap() = Some(
        serde_json::json!({"metadata":other,"metadata-location":before.metadata_location().unwrap()}),
    );
    let posts = warehouse.requests_to("POST", EXPIRY_RACE_TABLE_PATH).len();
    for request in requests {
        let lease = expiry_race_maintenance_session(&base);
        let error = executor
            .block_on(lease.plan_maintenance(request))
            .unwrap_err();
        assert!(
            error.to_string().contains("originally resolved table UUID"),
            "{error}"
        );
    }
    assert_eq!(
        warehouse.requests_to("POST", EXPIRY_RACE_TABLE_PATH).len(),
        posts
    );
}

#[test]
fn a_policy_only_edit_does_not_conflict_with_a_pending_rollback() {
    use crate::iceberg::spec::{SnapshotReference, SnapshotRetention};
    let target = Arc::new(Mutex::new(None));
    let desired = target.clone();
    let (intercept, held) = hold_request(move |r| {
        if r.method != "POST" || r.path() != EXPIRY_RACE_TABLE_PATH {
            return false;
        }
        matches!(expiry_race_request(r).updates.as_slice(),[TableUpdate::SetSnapshotRef{ref_name,reference}] if ref_name=="main" && *desired.lock().unwrap()==Some(reference.snapshot_id))
    });
    let (executor, warehouse, base, _) =
        adapter_with_catalog(RestTestCatalog::with_interceptor(intercept));
    let (before, a) = expiry_race_table(&executor, &base);
    let b = before.metadata().current_snapshot_id().unwrap();
    let policy = |n| SnapshotRetention::Branch {
        min_snapshots_to_keep: Some(n),
        max_snapshot_age_ms: Some(86400000),
        max_ref_age_ms: None,
    };
    let set_policy = |n| {
        executor.block_on(publish_fixture_updates(
            &base,
            before.identifier(),
            vec![TableUpdate::SetSnapshotRef {
                ref_name: "main".into(),
                reference: SnapshotReference::new(b, policy(n)),
            }],
            RequestShape::RefRetention,
            CatalogOperation::RollbackToSnapshot,
        ));
    };
    // The initial change must not enter the barrier. Use the recorded head to
    // distinguish a policy change from the pending move to the older root.
    *target.lock().unwrap() = Some(a);
    set_policy(1);
    let lease = expiry_race_maintenance_session(&base);
    let plan = executor
        .block_on(lease.plan_maintenance(recovery_request(&executor, &base, Some(a))))
        .unwrap();
    let posts = warehouse.requests_to("POST", EXPIRY_RACE_TABLE_PATH).len();
    let (during, result) = std::thread::scope(|scope| {
        let mut held = held;
        let change = scope.spawn(|| {
            executor
                .block_on(lease.execute(
                    ConnectorMetadataMaintenanceExecuteRequest::try_new(plan, context()).unwrap(),
                ))
                .unwrap()
        });
        executor.block_on(held.reached());
        set_policy(10);
        let during = read_expiry_race_table(&executor, &base, before.identifier());
        held.release();
        (during, change.join().unwrap())
    });
    assert_eq!(
        during.metadata().refs()["main"],
        SnapshotReference::new(b, policy(10))
    );
    assert!(
        matches!(
            result,
            ExternalMutationOutcome::KnownCommitted {
                effect: ExternalMutationEffect::Applied,
                ..
            }
        ),
        "{result:?}"
    );
    let after = read_expiry_race_table(&executor, &base, before.identifier());
    assert_eq!(
        after.metadata().refs()["main"],
        SnapshotReference::new(a, policy(1))
    );
    assert_eq!(
        warehouse.requests_to("POST", EXPIRY_RACE_TABLE_PATH).len(),
        posts + 2
    );
}
