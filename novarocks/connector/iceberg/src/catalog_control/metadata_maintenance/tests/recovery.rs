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
    let ((executor, warehouse, base, _), conflict) = adapter_with_commit_conflicts();
    let (before, a) = expiry_race_table(&executor, &base);
    let b = before.metadata().current_snapshot_id().unwrap();
    executor.block_on(publish_expiry_fixture_updates(
        &base,
        before.identifier(),
        vec![
            fixture_stats(a, "a"),
            fixture_stats(b, "b"),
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
    conflict.store(true, std::sync::atomic::Ordering::SeqCst);
    let result =
        executor
            .block_on(lease.execute(
                ConnectorMetadataMaintenanceExecuteRequest::try_new(plan, context()).unwrap(),
            ))
            .unwrap();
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
    assert_eq!(posts.len() - offset, 2);
    for post in &posts[offset..] {
        let commit = expiry_race_request(post);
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
