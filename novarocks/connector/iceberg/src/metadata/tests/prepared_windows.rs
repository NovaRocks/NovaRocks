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

use super::super::plan_splits_pruning_tests::{
    prepared_source_fixture_control, prepared_source_fixture_metadata,
    prepared_source_fixture_window, prepared_source_phase_support,
};
use super::*;

#[test]
fn original_async_change_window_reads_both_manifest_endpoints_across_a_rename() {
    use crate::catalog::{
        CatalogNamespaceName, catalog_request::CatalogPublicationRequest, error::CatalogOutcome,
    };
    use novarocks_connector_api::connector::{
        ConnectorCatalogMutation, ConnectorCatalogMutationOperation,
        ConnectorCatalogMutationRequest, ConnectorChangeWindowFacts,
        ConnectorChangeWindowNegativeWeight, ConnectorChangeWindowPartitionImpact,
        ConnectorChangeWindowVolume, ConnectorMetadataCpuPort, ConnectorOriginalResultScope,
        ExternalMutationEffect, ExternalMutationOutcome,
    };
    use novarocks_connector_types::{ConnectorColumnPath, ConnectorSchemaChange};
    use prepared_source_phase_support::{IoFixture, OriginalScope, PhasePort, written};
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    let (executor, _warehouse, connector) = connector();
    let from = executor.block_on(async {
        let outcome = crate::catalog::admission_test_support::publish_catalog_fixture(
            connector.runtime(),
            connector.incarnation,
            CatalogPublicationRequest::CreateNamespace {
                namespace: CatalogNamespaceName::new("endpoint_window"),
                properties: HashMap::new(),
                no_op_if_exists: false,
            },
        )
        .await;
        assert!(
            matches!(outcome, CatalogOutcome::KnownCommitted { .. }),
            "{outcome:?}"
        );
        let schema = Schema::builder()
            .with_fields(vec![Arc::new(NestedField::required(
                1,
                "id",
                Type::Primitive(PrimitiveType::Long),
            ))])
            .build()
            .unwrap();
        let outcome = crate::catalog::admission_test_support::publish_catalog_fixture(
            connector.runtime(),
            connector.incarnation,
            CatalogPublicationRequest::CreateTable {
                namespace: CatalogNamespaceName::new("endpoint_window"),
                creation: crate::iceberg::TableCreation::builder()
                    .name("t".into())
                    .schema(schema)
                    .format_version(FormatVersion::V2)
                    .build(),
                no_op_if_exists: false,
            },
        )
        .await;
        assert!(
            matches!(outcome, CatalogOutcome::KnownCommitted { .. }),
            "{outcome:?}"
        );
        let loaded = connector
            .runtime()
            .load_table_for_request_async("endpoint_window", "t", &context())
            .await
            .unwrap();
        let file = written(&loaded.table, "a");
        crate::commit::run::append_snapshot_for_test(
            connector.clone(),
            loaded.table,
            vec![file],
            "main".into(),
            std::collections::BTreeMap::new(),
        )
        .await
        .unwrap()
    });
    // Seed the rename through the existing catalog mutation author outside
    // the async driver. The scan below never calls this legacy sync route.
    let outcome = connector
        .execute(ConnectorCatalogMutationRequest {
            operation_id: novarocks_connector_types::testkit::connector_mutation_operation_id(),
            target: LocalConnectorBindingKey {
                catalog_name: connector.descriptor.catalog_name.clone(),
                incarnation: connector.incarnation,
            },
            operation: ConnectorCatalogMutationOperation::AlterSchema {
                column_condition: novarocks_connector_types::ColumnCondition::Unconditional,
                table: ConnectorTableIdentity {
                    catalog_name: connector.descriptor.catalog_name.clone(),
                    namespace: "endpoint_window".into(),
                    table: "t".into(),
                },
                changes: vec![ConnectorSchemaChange::RenameColumn {
                    path: ConnectorColumnPath {
                        segments: vec!["id".into()],
                    },
                    to: "renamed".into(),
                }],
            },
            context: context(),
        })
        .unwrap();
    assert!(
        matches!(
            outcome,
            ExternalMutationOutcome::KnownCommitted {
                effect: ExternalMutationEffect::Applied,
                ..
            }
        ),
        "{outcome:?}"
    );
    let prepare = async {
        connector
            .runtime()
            .control_state()
            .invalidate_table_cache("endpoint_window", "t");
        let loaded = connector
            .runtime()
            .load_table_for_request_async("endpoint_window", "t", &context())
            .await
            .unwrap();
        let file = written(&loaded.table, "b");
        let to = crate::commit::run::append_snapshot_for_test(
            connector.clone(),
            loaded.table,
            vec![file],
            "main".into(),
            std::collections::BTreeMap::new(),
        )
        .await
        .unwrap();
        connector
            .runtime()
            .control_state()
            .invalidate_table_cache("endpoint_window", "t");
        let physical = connector
            .runtime()
            .load_table_for_request_async("endpoint_window", "t", &context())
            .await
            .unwrap();
        let from_schema = physical
            .table
            .metadata()
            .snapshot_by_id(from)
            .unwrap()
            .schema(physical.table.metadata())
            .unwrap();
        let to_schema = physical
            .table
            .metadata()
            .snapshot_by_id(to)
            .unwrap()
            .schema(physical.table.metadata())
            .unwrap();
        assert_eq!(from_schema.field_by_id(1).unwrap().name, "id");
        assert_eq!(to_schema.field_by_id(1).unwrap().name, "renamed");
        assert_ne!(from_schema.schema_id(), to_schema.schema_id());
        let active = Arc::new(AtomicBool::new(false));
        let io = Arc::new(IoFixture {
            in_cpu: active.clone(),
            owned_reads: AtomicUsize::new(0),
            retained: Default::default(),
            reads: Default::default(),
        });
        let phase = Arc::new(PhasePort {
            in_cpu: active,
            descriptor: connector.descriptor.clone(),
            incarnation: connector.incarnation,
            calls: AtomicUsize::new(0),
        });
        let cpu: Arc<dyn ConnectorMetadataCpuPort> = phase.clone();
        let request_context = context().with_io_admission(io.clone());
        let original = ConnectorOriginalResultScope::from_original(Arc::new(OriginalScope(
            request_context.deadline(),
        )));
        let table =
            prepared_source_fixture_metadata(&connector, "endpoint_window", &request_context).await;

        let request =
            prepared_source_fixture_window(&connector, &table, "endpoint_window", from, to);
        let read = prepared_source_fixture_control(&connector, &request_context);
        let metadata = read.metadata();
        let session = novarocks_connector_api::connector::read_stack::ConnectorSession::try_new(
            "q",
            "u",
            "UTC",
            "en_US",
            std::time::SystemTime::UNIX_EPOCH,
        )
        .unwrap();
        // An unpolled typed borrower dispatches no work and installs
        // no opaque Source. The caller's original gate owns its inputs;
        // first poll installs Source custody before any worker/foreign poll.
        let mut unpolled_owner = None;
        let borrower =
            metadata.prepare_source_read(&session, &request, &cpu, &original, &mut unpolled_owner);
        drop(borrower);
        assert!(unpolled_owner.is_none());
        assert_eq!(phase.calls.load(Ordering::SeqCst), 0);
        drop(unpolled_owner);
        let mut owner = None;
        let scan = io
            .reads
            .observe(metadata.prepare_source_read(&session, &request, &cpu, &original, &mut owner))
            .await
            .unwrap();
        assert_eq!(scan.to_metadata().schema().field(0).name(), "renamed");
        owner
            .as_ref()
            .unwrap()
            .validate_owner(&LocalConnectorBindingKey {
                catalog_name: connector.descriptor.catalog_name.clone(),
                incarnation: connector.incarnation,
            })
            .unwrap();
        assert_eq!(
            scan.window_facts(),
            Some(&ConnectorChangeWindowFacts::Difference {
                negative_weight: ConnectorChangeWindowNegativeWeight::Absent,
                partition_impact: ConnectorChangeWindowPartitionImpact::Unpartitioned,
                volume: ConnectorChangeWindowVolume {
                    source_event_rows_upper_bound: 3,
                    source_data_file_bytes: 128
                },
            })
        );
        let paths = io.reads.events();
        for id in [from, to] {
            let list = physical
                .table
                .metadata()
                .snapshot_by_id(id)
                .unwrap()
                .manifest_list();
            assert_eq!(
                paths
                    .iter()
                    .filter(|(event, path)| *event == "list" && path == list)
                    .count(),
                1
            );
        }
        let bodies = paths
            .iter()
            .filter(|(event, _)| *event == "data")
            .map(|(_, path)| path)
            .collect::<Vec<_>>();
        assert_eq!(bodies.len(), 1);
        let decoded = paths
            .iter()
            .filter(|(event, _)| *event == "decoded")
            .map(|(_, path)| path)
            .collect::<Vec<_>>();
        assert_eq!(bodies, decoded);
        assert!(io.retained.load(Ordering::SeqCst) > 0);
        let weak = Arc::downgrade(owner.as_ref().unwrap().value::<crate::catalog_control::statistics::scoped_cpu::IcebergMetadataCpuOriginal>(connector.descriptor.catalog_name.as_str()).unwrap());
        assert!(weak.upgrade().is_some());
        let receipt = io.reads.receipt();
        assert_eq!(receipt.changes.len(), 1);
        assert!(receipt.changes[0].ends_with("/b.parquet"));
        assert_eq!(
            receipt.endpoints,
            [(from, "renamed".to_string()), (to, "renamed".to_string())]
        );
        std::future::poll_fn(|cx| cpu.poll_closed(cx))
            .await
            .unwrap();
        drop(owner);
        assert!(
            weak.upgrade().is_none(),
            "the received value does not hide a runtime Source alias"
        );
        assert!(io.retained.load(Ordering::SeqCst) > 0);
        drop(scan);
        drop(read);
        assert_eq!(io.retained.load(Ordering::SeqCst), 0);
    };
    executor.block_on(prepare);
}
