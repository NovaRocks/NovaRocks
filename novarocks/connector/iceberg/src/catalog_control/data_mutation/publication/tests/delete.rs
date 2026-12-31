// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

use super::*;
use crate::iceberg::NamespaceIdent;

fn load_delete_target(
    connector: &IcebergMetadata,
    context: ConnectorRequestContext,
) -> novarocks_connector_api::connector::ConnectorTableMetadata {
    connector
        .load_table(
            novarocks_connector_api::connector::ConnectorTableRequest {
                table: novarocks_connector_types::ConnectorTableIdentity {
                    catalog_name: connector.descriptor().catalog_name.clone(),
                    namespace: "db".into(),
                    table: "t".into(),
                },
                resolution:
                    novarocks_connector_api::connector::ConnectorTableResolution::StrictBaseTable,
                context,
            },
            &mut novarocks_connector_api::connector::read_stack::ConnectorReadSchemaCreation::new(
                novarocks_scalar_types::ValueTypeStorageLifetime::pure(),
                &mut |_| Ok(()),
                &mut |_| Ok(()),
            ),
        )
        .unwrap()
}

fn delete_plan(
    adapter: &IcebergDataMutationAdapter,
    connector: &IcebergMetadata,
) -> ConnectorDataMutationPlan {
    delete_plan_on(adapter, connector, table_context())
}

fn delete_plan_on(
    adapter: &IcebergDataMutationAdapter,
    connector: &IcebergMetadata,
    context: ConnectorRequestContext,
) -> ConnectorDataMutationPlan {
    let table = load_delete_target(connector, context.clone());
    adapter
        .plan_mutation(
            ConnectorDataMutationPlanningRequest::try_new(
                novarocks_connector_types::testkit::connector_mutation_operation_id(),
                adapter.binding_key().clone(),
                ConnectorDataMutationOperation::DeleteByCondition {
                    table: table.table,
                    condition: ConnectorDeleteCondition::AllRows,
                },
                context,
            )
            .unwrap(),
        )
        .unwrap()
}

fn current_delete_test_table(
    executor: &tokio::runtime::Runtime,
    connector: &IcebergMetadata,
) -> crate::iceberg::table::Table {
    executor.block_on(
        crate::catalog::admission_test_support::load_static_fixture_table(
            connector.runtime(),
            &TableIdent::new(NamespaceIdent::new("db".into()), "t".into()),
        ),
    )
}

fn seed_delete_test_data(
    executor: &tokio::runtime::Runtime,
    connector: &IcebergMetadata,
    ordinal: usize,
    rows: u64,
) {
    use crate::commit::model::AddedContent;
    use crate::iceberg::spec::{DataContentType, DataFileBuilder, DataFileFormat, Struct};
    let table = current_delete_test_table(executor, connector);
    let file = DataFileBuilder::default()
        .content(DataContentType::Data)
        .file_path(format!(
            "{}/data/test-{ordinal}.parquet",
            table.metadata().location()
        ))
        .file_format(DataFileFormat::Parquet)
        .record_count(rows)
        .partition(Struct::empty())
        .partition_spec_id(table.metadata().default_partition_spec_id())
        .file_size_in_bytes(8)
        .build()
        .unwrap();
    let content =
        AddedContent::new_logical_data(file, table.metadata().default_partition_spec_id()).unwrap();
    executor
        .block_on(crate::commit::run::append_contents_for_test(
            connector.clone(),
            table,
            vec![content],
            "main".into(),
            BTreeMap::new(),
        ))
        .unwrap();
}

fn with_delete_test_catalog(
    connector: &Arc<IcebergMetadata>,
    catalog: Arc<dyn crate::catalog::NovaRocksCatalog>,
) -> Arc<IcebergMetadata> {
    Arc::new(IcebergMetadata::new(
        connector.descriptor().clone(),
        connector.incarnation(),
        Arc::new(IcebergMetadataContext::with_catalog_for_test(
            connector.runtime().control_state().clone(),
            connector.runtime().resources().clone(),
            catalog,
        )),
    ))
}

fn committed_delete_receipt(
    outcome: ExternalMutationOutcome<ConnectorDataMutationReceipt>,
) -> ConnectorDataMutationReceipt {
    let ExternalMutationOutcome::KnownCommitted { receipt, .. } = outcome else {
        panic!("Expected committed DELETE: {outcome:?}");
    };
    receipt
}

#[test]
fn metadata_delete_update_count_checks_the_snapshot_summary_formula() {
    let counts = |deleted: Option<u64>, positions: Option<u64>, equalities: Option<u64>| {
        let properties = [
            ("deleted-records", deleted),
            ("removed-position-deletes", positions),
            ("removed-equality-deletes", equalities),
        ]
        .into_iter()
        .filter_map(|(key, value)| Some((key.into(), value?.to_string())))
        .collect();
        deleted_rows_from_summary(&properties).unwrap()
    };
    assert_eq!(counts(Some(19), Some(3), Some(5)), Some(11));
    assert_eq!(counts(Some(5), Some(5), None), Some(0));
    assert_eq!(
        counts(Some(i64::MAX as u64), None, None),
        Some(i64::MAX as u64)
    );
    assert_eq!(counts(None, Some(5), None), None);
    assert_eq!(counts(Some(5), Some(5), Some(3)), None);
    assert_eq!(counts(Some(i64::MAX as u64 + 1), None, None), None);
    assert_eq!(counts(Some(u64::MAX), Some(u64::MAX), Some(u64::MAX)), None);
    assert!(
        deleted_rows_from_summary(&HashMap::from([("deleted-records".into(), "-1".into())]))
            .is_err()
    );
}

#[test]
fn metadata_delete_creates_the_first_snapshot_in_every_supported_format() {
    use crate::catalog_control::data_mutation::tests::exact_connector_with_table;
    use crate::iceberg::spec::{FormatVersion, NestedField, PrimitiveType, Type};

    for version in [FormatVersion::V1, FormatVersion::V2, FormatVersion::V3] {
        let (executor, _warehouse, connector) = exact_connector_with_table(
            version,
            NestedField::optional(1, "value", Type::Primitive(PrimitiveType::Long)),
            vec![],
            None,
        );
        let adapter = IcebergDataMutationAdapter::try_new(Arc::clone(&connector)).unwrap();
        let plan = delete_plan(&adapter, &connector);
        let request = ConnectorDataMutationExecuteRequest::new(plan, table_context());
        let committed = adapter.execute(request).unwrap();
        let receipt = committed_delete_receipt(committed);
        let after = current_delete_test_table(&executor, &connector);
        let snapshot = after.metadata().current_snapshot().unwrap();
        assert_eq!(snapshot.summary().operation, Operation::Delete);
        assert_eq!(receipt.deleted_rows(), None);
    }
}

#[test]
fn metadata_delete_retries_definite_conflicts_with_a_new_manifest_list() {
    use crate::catalog::admission_test_support::all_admitted_recording_with_snapshot_trace_and_send_fault;
    use crate::catalog_control::data_mutation::tests::exact_connector_with_table;
    use crate::iceberg::spec::{FormatVersion, NestedField, PrimitiveType, Type};

    for retries in [0, 1] {
        let (executor, _warehouse, base) = exact_connector_with_table(
            FormatVersion::V2,
            NestedField::optional(1, "value", Type::Primitive(PrimitiveType::Long)),
            vec![
                ("commit.retry.num-retries".into(), retries.to_string()),
                ("commit.retry.min-wait-ms".into(), "0".into()),
                ("commit.retry.max-wait-ms".into(), "0".into()),
            ],
            None,
        );
        seed_delete_test_data(&executor, &base, 1, 3);
        let prior = current_delete_test_table(&executor, &base)
            .metadata()
            .current_snapshot_id();
        let sent = Arc::new(Mutex::new(Vec::new()));
        let recorded = Arc::clone(&sent);
        let catalog = all_admitted_recording_with_snapshot_trace_and_send_fault(
            Arc::clone(base.runtime().novarocks_catalog()),
            Arc::new(move |_, updates| {
                for update in updates {
                    if let TableUpdate::AddSnapshot { snapshot } = update {
                        assert_eq!(snapshot.summary().operation, Operation::Delete);
                        recorded
                            .lock()
                            .unwrap()
                            .push((snapshot.snapshot_id(), snapshot.manifest_list().to_owned()));
                    }
                }
            }),
            Arc::new(Mutex::new(Vec::new())),
            Arc::new(Mutex::new(Some(
                crate::iceberg::ErrorKind::CatalogCommitConflicts,
            ))),
        );
        let connector = with_delete_test_catalog(&base, catalog);
        let adapter = IcebergDataMutationAdapter::try_new(Arc::clone(&connector)).unwrap();
        let plan = delete_plan(&adapter, &connector);
        let outcome = adapter
            .execute(ConnectorDataMutationExecuteRequest::new(
                plan,
                table_context(),
            ))
            .unwrap();
        let after = current_delete_test_table(&executor, &base);
        let snapshots = sent.lock().unwrap();
        if retries == 0 {
            let ExternalMutationOutcome::KnownUncommitted { failure, .. } = outcome else {
                panic!("expected retry exhaustion: {outcome:?}");
            };
            assert_eq!(
                failure.failure_fact().reason(),
                connector_reason::ICEBERG_COMMIT_ERROR
            );
            assert!(
                failure
                    .connector_source()
                    .unwrap()
                    .public_failure_detail()
                    .unwrap()
                    .starts_with("Failed to commit during delete: ")
            );
            assert_eq!(snapshots.len(), 1);
            assert_eq!(after.metadata().current_snapshot_id(), prior);
        } else {
            let receipt = committed_delete_receipt(outcome);
            assert_eq!(snapshots.len(), 2);
            let (first_id, first_list) = &snapshots[0];
            let (winning_id, winning_list) = &snapshots[1];
            assert_eq!(first_id, winning_id);
            assert_ne!(first_list, winning_list);
            let snapshot = after.metadata().current_snapshot().unwrap();
            assert_eq!(snapshot.snapshot_id(), *winning_id);
            assert_eq!(snapshot.manifest_list(), winning_list.as_str());
            assert_eq!(receipt.deleted_rows(), Some(3));
        }
    }
}

#[test]
fn metadata_delete_adjudicates_the_actual_snapshot_count_after_a_lost_reply() {
    use crate::catalog::admission_test_support::all_admitted_recording_with_lost_reply;

    for (files, expected) in [(vec![3], Some(3)), (vec![i64::MAX as u64, 1], None)] {
        let (executor, _warehouse, base) = exact_connector_with_empty_table();
        let sends = Arc::new(AtomicUsize::new(0));
        let recorded = Arc::clone(&sends);
        let catalog = all_admitted_recording_with_lost_reply(
            Arc::clone(base.runtime().novarocks_catalog()),
            Arc::new(move |_, _| {
                recorded.fetch_add(1, Ordering::SeqCst);
            }),
        );
        let connector = with_delete_test_catalog(&base, catalog);
        let adapter = IcebergDataMutationAdapter::try_new(Arc::clone(&connector)).unwrap();
        // E has no files. The real first B includes appends that committed
        // after planning. Each authored file count fits Iceberg's Avro long.
        let planning = table_context();
        let plan = delete_plan_on(&adapter, &connector, planning.clone());
        let facts = plan.facts().clone();
        let frozen = Arc::downgrade(plan.frozen::<PlannedIcebergMutation>().unwrap());
        for (i, rows) in files.into_iter().enumerate() {
            seed_delete_test_data(&executor, &base, i, rows);
        }
        let request = ConnectorDataMutationExecuteRequest::new(plan, planning.clone());
        let extension = request
            .context
            .request_scope_extension_or_insert_with(|| 0_u64);
        let weak = Arc::downgrade(&extension);
        drop(extension);
        let ExternalMutationOutcome::CommitUnknown { failure, evidence } =
            adapter.execute(request).unwrap()
        else {
            panic!("lost reply must preserve the original unknown");
        };
        assert_eq!(
            failure.failure_fact().reason(),
            connector_reason::ICEBERG_COMMIT_STATE_UNKNOWN
        );
        assert!(
            failure
                .connector_source()
                .unwrap()
                .public_failure_detail()
                .unwrap()
                .starts_with("Failed to commit during delete: [CommitUnknown]")
        );
        let after = current_delete_test_table(&executor, &base);
        let snapshot = after.metadata().current_snapshot().unwrap();
        seed_delete_test_data(&executor, &base, 2, 7);
        assert_ne!(
            current_delete_test_table(&executor, &base)
                .metadata()
                .current_snapshot_id(),
            Some(snapshot.snapshot_id())
        );
        let receipt = committed_delete_receipt(
            adapter
                .reconcile(
                    ConnectorDataMutationReconcileRequest::try_new(
                        &facts,
                        evidence,
                        planning.after_external_effect(),
                    )
                    .unwrap(),
                )
                .unwrap(),
        );
        assert_eq!(receipt.deleted_rows(), expected);
        assert!(frozen.upgrade().is_none());
        assert_eq!(sends.load(Ordering::SeqCst), 1);
        assert!(
            weak.upgrade().is_none(),
            "retained evidence must not pin the preparation scope"
        );
    }
}

#[test]
fn metadata_delete_refuses_a_replaced_target_before_catalog_send() {
    use crate::catalog::admission_test_support::{all_admitted_recording, publish_catalog_fixture};
    use crate::catalog::catalog_request::CatalogPublicationRequest;
    use crate::catalog::{CatalogNamespaceName, CatalogTableName};

    let (executor, _warehouse, base) = exact_connector_with_empty_table();
    let source = current_delete_test_table(&executor, &base);
    let sends = Arc::new(AtomicUsize::new(0));
    let recorded = Arc::clone(&sends);
    let catalog = all_admitted_recording(
        Arc::clone(base.runtime().novarocks_catalog()),
        Arc::new(move |_, _| {
            recorded.fetch_add(1, Ordering::SeqCst);
        }),
    );
    let connector = with_delete_test_catalog(&base, catalog);
    let adapter = IcebergDataMutationAdapter::try_new(Arc::clone(&connector)).unwrap();
    let plan = delete_plan(&adapter, &connector);

    let dropped = executor.block_on(publish_catalog_fixture(
        base.runtime(),
        base.incarnation(),
        CatalogPublicationRequest::DropTable {
            table: CatalogTableName::new("db", "t"),
            no_op_if_missing: false,
            purge: false,
            capture: None,
        },
    ));
    assert!(matches!(dropped, CatalogOutcome::KnownCommitted { .. }));
    let recreated = executor.block_on(publish_catalog_fixture(
        base.runtime(),
        base.incarnation(),
        CatalogPublicationRequest::CreateTable {
            namespace: CatalogNamespaceName::new("db"),
            creation: crate::iceberg::TableCreation::builder()
                .name("t".into())
                .schema(source.metadata().current_schema().as_ref().clone())
                .build(),
            no_op_if_exists: false,
        },
    ));
    assert!(matches!(recreated, CatalogOutcome::KnownCommitted { .. }));

    let outcome = adapter
        .execute(ConnectorDataMutationExecuteRequest::new(
            plan,
            table_context(),
        ))
        .unwrap();
    let ExternalMutationOutcome::KnownUncommitted { failure, .. } = outcome else {
        panic!("expected UUID validation failure: {outcome:?}");
    };
    assert_eq!(
        failure.failure_fact().reason(),
        connector_reason::ICEBERG_COMMIT_VALIDATION_CONFLICT
    );
    assert!(
        failure
            .connector_source()
            .unwrap()
            .public_failure_detail()
            .unwrap()
            .starts_with("Failed to commit during delete: ")
    );
    assert_eq!(sends.load(Ordering::SeqCst), 0);
    let replacement = current_delete_test_table(&executor, &base);
    assert_ne!(source.metadata().uuid(), replacement.metadata().uuid());
    assert!(replacement.metadata().current_snapshot_id().is_none());
}

#[test]
fn metadata_delete_retains_the_predicate_only_for_its_original_request() {
    exercise_predicate(false, false);
}

#[test]
fn sealed_predicate_delete_preserves_rejection_and_recovers_a_lost_reply() {
    exercise_predicate(true, true);
    exercise_predicate(true, false);
}

fn exercise_predicate(all_match: bool, reject: bool) {
    use crate::catalog_control::data_mutation::tests::exact_connector_with_table;
    use crate::commit::delete_condition::DeleteCondition;
    use crate::commit::model::AddedContent;
    use crate::iceberg::spec::{DataContentType, DataFileBuilder, DataFileFormat, Datum, Struct};
    use crate::iceberg::spec::{FormatVersion, NestedField, PrimitiveType, Type};
    use crate::typed_read::IcebergColumnHandle;
    use novarocks_connector_types::{ConnectorValue, Domain, TupleDomain};

    let (executor, _warehouse, base) = exact_connector_with_table(
        FormatVersion::V2,
        NestedField::optional(1, "value", Type::Primitive(PrimitiveType::Long)),
        vec![("commit.retry.num-retries".into(), "0".into())],
        None,
    );
    let table = current_delete_test_table(&executor, &base);
    let file = DataFileBuilder::default()
        .content(DataContentType::Data)
        .file_path(format!(
            "{}/data/mixed.parquet",
            table.metadata().location()
        ))
        .file_format(DataFileFormat::Parquet)
        .record_count(2)
        .partition(Struct::empty())
        .partition_spec_id(table.metadata().default_partition_spec_id())
        .file_size_in_bytes(8)
        .null_value_counts(HashMap::from([(1, 0)]))
        .value_counts(HashMap::from([(1, 2)]))
        .lower_bounds(HashMap::from([(1, Datum::long(1))]))
        .upper_bounds(HashMap::from([(
            1,
            Datum::long(if all_match { 1 } else { 2 }),
        )]))
        .build()
        .unwrap();
    let content =
        AddedContent::new_logical_data(file, table.metadata().default_partition_spec_id()).unwrap();
    executor
        .block_on(crate::commit::run::append_contents_for_test(
            base.as_ref().clone(),
            table,
            vec![content],
            "main".into(),
            BTreeMap::new(),
        ))
        .unwrap();

    let (connector, recorded) = observe_mutation(&base, reject);
    let adapter = IcebergDataMutationAdapter::try_new(Arc::clone(&connector)).unwrap();
    let context = table_context();
    let target = load_delete_target(&connector, context.clone());
    let source = current_delete_test_table(&executor, &base);
    let schema = source.metadata().current_schema();
    let column = IcebergColumnHandle::base_column_of(schema, 1).unwrap();
    let domain = Domain::single_value(ConnectorValue::BigInt(1)).unwrap();
    let condition = DeleteCondition::from_enforced(
        schema,
        &TupleDomain::with_column_domains(BTreeMap::from([(column, domain)])).unwrap(),
    )
    .unwrap();
    let digest = condition.digest().unwrap();
    let fact = Arc::new(IcebergDeleteConditionFact {
        condition,
        table_uuid: source.metadata().uuid(),
        snapshot_id: source.metadata().current_snapshot_id().unwrap(),
        metadata_identity: crate::read_snapshot::metadata_identity(source.metadata()).unwrap(),
        partition_proof_digest: [7; 32],
        digest,
        _retention: None,
    });
    let weak = Arc::downgrade(&fact);
    let payload = ConnectorProcessLocalPayload::new(adapter.key.clone(), fact);
    let plan = adapter
        .plan_mutation(
            ConnectorDataMutationPlanningRequest::try_new_with_process_local(
                novarocks_connector_types::testkit::connector_mutation_operation_id(),
                adapter.key.clone(),
                ConnectorDataMutationOperation::DeleteByCondition {
                    table: target.table,
                    condition: ConnectorDeleteCondition::SealedPredicate { digest },
                },
                Some(payload),
                context.clone(),
            )
            .unwrap(),
        )
        .unwrap();
    assert!(weak.upgrade().is_some());
    let facts = plan.facts().clone();
    let request = ConnectorDataMutationExecuteRequest::new(plan, context.clone());
    let outcome = adapter.execute(request).unwrap();
    assert!(
        weak.upgrade().is_none(),
        "the predicate must be released when execution exits"
    );
    if all_match {
        if reject {
            assert!(
                matches!(&outcome, ExternalMutationOutcome::KnownUncommitted { failure, .. }
                if failure.kind() == ConnectorMutationFailureKind::Conflict
                && failure.failure_fact().reason() == connector_reason::ICEBERG_COMMIT_ERROR),
                "{outcome:?}"
            );
        } else {
            let ExternalMutationOutcome::CommitUnknown { evidence, .. } = outcome else {
                panic!("predicate delete lost response: {outcome:?}");
            };
            let receipt = committed_delete_receipt(
                adapter
                    .reconcile(
                        ConnectorDataMutationReconcileRequest::try_new(
                            &facts,
                            evidence,
                            context.after_external_effect(),
                        )
                        .unwrap(),
                    )
                    .unwrap(),
            );
            assert_eq!(receipt.deleted_rows(), Some(2));
        }
        assert_eq!(recorded.load(Ordering::SeqCst), 1);
        return;
    }
    let ExternalMutationOutcome::KnownUncommitted { failure, .. } = outcome else {
        panic!("expected the B file to be a partial match: {outcome:?}");
    };
    assert_eq!(
        failure.failure_fact().reason(),
        connector_reason::ICEBERG_COMMIT_VALIDATION_CONFLICT
    );
    let detail = failure
        .connector_source()
        .unwrap()
        .public_failure_detail()
        .unwrap();
    assert!(detail.starts_with("Failed to commit during delete: "));
    assert!(detail.contains("some, but not all"));
    assert_eq!(recorded.load(Ordering::SeqCst), 0);
}

#[test]
fn truncate_and_branch_delete_keep_catalog_rejections_and_observe_the_exact_snapshot_after_reply_loss()
 {
    use crate::catalog_control::data_mutation::tests::exact_connector_with_table;
    use crate::iceberg::spec::{FormatVersion, NestedField, PrimitiveType, Type};
    for (branch, reject) in [(false, true), (false, false), (true, true), (true, false)] {
        let (executor, warehouse, base) = exact_connector_with_table(
            FormatVersion::V3,
            NestedField::optional(1, "value", Type::Primitive(PrimitiveType::Long)),
            vec![("commit.retry.num-retries".into(), "0".into())],
            None,
        );
        seed_delete_test_data(&executor, &base, 0, 3);
        let table = current_delete_test_table(&executor, &base);
        let initial = table.metadata().current_snapshot_id().unwrap();
        let point_dev_at_initial = || {
            executor.block_on(async {
                let request = crate::rest_protocol::wire::CommitTableRequest {
                    identifier: Some(table.identifier().clone()),
                    requirements: vec![crate::iceberg::TableRequirement::UuidMatch {
                        uuid: table.metadata().uuid(),
                    }],
                    updates: vec![TableUpdate::SetSnapshotRef {
                        ref_name: "dev".into(),
                        reference: crate::ref_snapshot::moved_reference(None, initial, true),
                    }],
                };
                reqwest::Client::builder()
                    .no_proxy()
                    .build()
                    .unwrap()
                    .post(format!("{}/v1/namespaces/db/tables/t", warehouse.uri()))
                    .body(serde_json::to_vec(&request).unwrap())
                    .header("content-type", "application/json")
                    .send()
                    .await
                    .unwrap()
                    .error_for_status()
                    .unwrap();
            })
        };
        if branch {
            point_dev_at_initial();
        }
        let (connector, sends) = observe_mutation(&base, reject);
        let adapter = IcebergDataMutationAdapter::try_new(Arc::clone(&connector)).unwrap();
        let context = table_context();
        let target = load_delete_target(&connector, context.clone());
        let operation = if branch {
            ConnectorDataMutationOperation::truncate(target.table, "dev").unwrap()
        } else {
            ConnectorDataMutationOperation::truncate_main(target.table)
        };
        let plan = adapter
            .plan_mutation(
                ConnectorDataMutationPlanningRequest::try_new(
                    novarocks_connector_types::testkit::connector_mutation_operation_id(),
                    adapter.binding_key().clone(),
                    operation,
                    context.clone(),
                )
                .unwrap(),
            )
            .unwrap();
        let facts = plan.facts().clone();
        let frozen = Arc::downgrade(plan.frozen::<PlannedIcebergMutation>().unwrap());
        let outcome = adapter
            .execute(ConnectorDataMutationExecuteRequest::new(
                plan,
                context.clone(),
            ))
            .unwrap();
        assert!(frozen.upgrade().is_none());
        assert_eq!(sends.load(Ordering::SeqCst), 1, "{outcome:?}");
        let after = current_delete_test_table(&executor, &base);
        let reference = if branch { "dev" } else { "main" };
        let applied = target_snapshot_id(after.metadata(), reference)
            .unwrap()
            .unwrap();
        if reject {
            assert!(
                matches!(&outcome, ExternalMutationOutcome::KnownUncommitted { failure, .. }
                if failure.kind() == ConnectorMutationFailureKind::Conflict),
                "{outcome:?}"
            );
            assert_eq!(applied, initial);
            continue;
        }
        let ExternalMutationOutcome::CommitUnknown { evidence, .. } = outcome else {
            panic!("expected loss after actual commit: {outcome:?}");
        };
        assert_ne!(applied, initial);
        let cached = connector
            .runtime()
            .load_table_for_request("db", "t", &context)
            .unwrap();
        assert_eq!(
            target_snapshot_id(cached.table.metadata(), reference).unwrap(),
            Some(initial)
        );
        if branch {
            assert_eq!(after.metadata().current_snapshot_id(), Some(initial));
            // Move dev off the applied snapshot entirely before the only lookup.
            point_dev_at_initial();
            let moved = current_delete_test_table(&executor, &base);
            assert_eq!(
                target_snapshot_id(moved.metadata(), "dev").unwrap(),
                Some(initial)
            );
            assert!(moved.metadata().snapshot_by_id(applied).is_some());
        }
        let receipt = committed_delete_receipt(
            adapter
                .reconcile(
                    ConnectorDataMutationReconcileRequest::try_new(
                        &facts,
                        evidence,
                        context.after_external_effect(),
                    )
                    .unwrap(),
                )
                .unwrap(),
        );
        assert_eq!(receipt.plan_digest(), facts.plan_digest());
        assert_eq!(sends.load(Ordering::SeqCst), 1);
        assert!(frozen.upgrade().is_none());
    }
}
