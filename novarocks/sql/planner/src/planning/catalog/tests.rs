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

use std::num::NonZeroU64;
use std::sync::Arc;

use super::*;

#[test]
fn m07_external_view_rejects_complete_nested_private_type_without_top_domain() {
    use arrow::datatypes::{DataType, Field};
    use novarocks_scalar_types::arrow_logical_type::{LogicalType, field_with_logical_type};
    use std::sync::Arc;

    let mut catalog = PlannerMemoryCatalog::default();
    register_test_connector_read_table(
        &mut catalog,
        "default",
        "nested",
        vec![ColumnDef {
            name: "state".into(),
            data_type: DataType::List(Arc::new(field_with_logical_type(
                Field::new("item", DataType::Binary, true),
                LogicalType::Percentile,
            ))),
            nullable: true,
            write_default: None,
            logical_type: Some(novarocks_catalog_types::schema::SqlType::Array(Box::new(
                novarocks_catalog_types::schema::SqlType::Percentile,
            ))),
        }],
    )
    .unwrap();
    let query = &novarocks_sql_parser::parser::parse_query("SELECT state FROM nested").unwrap();
    let functions = sql_catalog![Identity];
    assert_eq!(
        analyze_view_query(
            query,
            &catalog,
            "default",
            functions,
            crate::constant::test_constant_policy(),
            &crate::compiler::SqlCompileControl::unbounded()
        )
        .map_err(|error| error.to_string()),
        Err("Object and Percentile result domains are unsupported for persisted schemas".into())
    );
}

fn test_binding_allocator() -> crate::binding::SqlTableBindingAllocator {
    crate::binding::SqlTableBindingAllocator::try_new_for_test(
        NonZeroU64::new(17).expect("test scope is nonzero"),
    )
    .expect("test allocator")
}

fn connector_read_materialization(
    binding: crate::binding::SqlTableBindingId,
) -> crate::catalog::ResolvedAnalyzerTable {
    materialize_connector_read_table(ConnectorReadTableFacts {
        catalog: "ice".to_string(),
        namespace: "analytics".to_string(),
        table: "orders".to_string(),
        columns: vec![ColumnDef {
            name: "order_id".to_string(),
            data_type: arrow::datatypes::DataType::Int64,
            nullable: false,
            write_default: None,
            logical_type: None,
        }],
        iceberg_row_lineage_metadata_columns: Vec::new(),
        schema: Arc::new(arrow::datatypes::Schema::new(vec![
            arrow::datatypes::Field::new("order_id", arrow::datatypes::DataType::Int64, false),
        ])),
        binding,
        selector: novarocks_connector_types::ConnectorReadSelector::Current,
        planning_facts: novarocks_connector_types::ConnectorTablePlanningFacts::empty(),
    })
    .expect("materialize connector test facts")
    .into_resolved_table()
}

fn parsed_time_travel_clause(sql: &str) -> QueryPeriod {
    let query = novarocks_sql_parser::parser::parse_query(sql).expect("parse time travel");
    let SetExpr::Select(select) = query.body.as_ref() else {
        panic!("expected select query");
    };
    let Some(novarocks_sql_parser::ast::Relation::Table(table)) = &select.from else {
        panic!("table relation");
    };
    let version = table.query_period.as_ref().expect("query period");
    version.clone()
}

fn time_travel_metadata() -> SqlTimeTravelReferenceMetadataFacts {
    SqlTimeTravelReferenceMetadataFacts::try_new(
        vec![10, 20],
        vec![
            SqlTimeTravelSnapshotLogFacts::new(10, 1_700_000_000_000),
            SqlTimeTravelSnapshotLogFacts::new(20, 1_700_000_001_000),
        ],
        vec![
            SqlTimeTravelNamedReferenceFacts::try_new(
                "dev".to_string(),
                SqlTimeTravelReferenceKind::Branch,
                20,
            )
            .expect("valid named reference"),
            SqlTimeTravelNamedReferenceFacts::try_new(
                "backup".to_string(),
                SqlTimeTravelReferenceKind::Tag,
                20,
            )
            .expect("valid named reference"),
        ],
        Some(20),
    )
    .expect("valid snapshot facts")
}

#[test]
fn test_catalog_fixture_registers_only_catalog_visible_schema_facts() {
    let mut catalog = PlannerMemoryCatalog::default();
    catalog
        .create_database("analytics")
        .expect("create database");
    register_test_connector_read_table(
        &mut catalog,
        "analytics",
        "orders",
        vec![ColumnDef {
            name: "order_id".to_string(),
            data_type: arrow::datatypes::DataType::Int64,
            nullable: false,
            write_default: None,
            logical_type: None,
        }],
    )
    .expect("register sealed connector fixture");
    assert!(catalog.get("analytics", "orders").is_ok());
}

#[test]
fn sqlx4a_catalog_binding_facts_are_opaque_and_fail_closed() {
    let mut allocator = test_binding_allocator();
    let original = allocator.allocate().expect("original binding");
    let replacement = allocator.allocate().expect("replacement binding");
    let materialization = connector_read_materialization(original);

    let identity = materialization_identity_facts(&materialization);
    assert_eq!(identity.fqn(), "ice.analytics.orders");
    assert!(identity.matches("ice", "analytics", "orders"));
    assert!(!identity.matches("ice", "analytics", "customers"));
    validate_materialization_binding(&materialization, original)
        .expect("original binding validates");
    assert!(validate_materialization_binding(&materialization, replacement).is_err());

    let local = attach_binding_to_local_materialization(materialization, replacement);
    validate_materialization_binding(&local, replacement)
        .expect("local materialization carries the replacement token");
    assert!(validate_materialization_binding(&local, original).is_err());
    assert_eq!(materialization_identity_facts(&local), identity);
}

#[test]
fn query_local_overlay_name_keeps_the_original_binding_and_scan_contract() {
    let mut allocator = test_binding_allocator();
    let binding = allocator.allocate().unwrap();
    let original = connector_read_materialization(binding);
    let projected = project_query_local_overlay_name(original.clone(), "ANALYTICS", "OrDeRs")
        .expect("same relation in the query-local SQL catalog");
    assert_eq!(
        materialization_identity_facts(&projected).fqn(),
        "default_catalog.analytics.orders"
    );
    assert_eq!(
        materialization_identity_facts(&original).fqn(),
        "ice.analytics.orders"
    );
    let (
        crate::planner::table::ScanSource::Sql(projected_source),
        crate::planner::table::ScanSource::Sql(original_source),
    ) = (&projected.planner.source, &original.planner.source);
    let mut expected_source = original_source.clone();
    expected_source.table.catalog = "default_catalog".to_string();
    assert_eq!(projected_source, &expected_source);
    assert_eq!(projected.planner.name, original.planner.name);
    assert_eq!(projected.catalog.columns, original.catalog.columns);
    assert_eq!(table_binding_id(&projected), binding);
}

#[test]
fn query_local_overlay_name_refuses_a_different_relation() {
    let mut allocator = test_binding_allocator();
    let binding = allocator.allocate().unwrap();
    let original = connector_read_materialization(binding);
    assert!(project_query_local_overlay_name(original.clone(), "other", "orders").is_err());
    assert!(project_query_local_overlay_name(original, "analytics", "customers").is_err());
}

#[test]
fn query_local_overlay_name_does_not_hide_a_mismatched_planner_source() {
    let mut allocator = test_binding_allocator();
    let binding = allocator.allocate().unwrap();
    let mut original = connector_read_materialization(binding);
    let crate::planner::table::ScanSource::Sql(source) = &mut original.planner.source;
    source.table.catalog = "other".to_string();
    assert!(project_query_local_overlay_name(original, "analytics", "orders").is_err());
}

#[test]
fn public_mv_storage_projects_mapping_without_changing_scan_names_or_binding() {
    use crate::planner::table::{ScanSource, SqlScanKind, SqlTableVersionSelector};
    use novarocks_scalar_types::FunctionValueType;

    let mut allocator = test_binding_allocator();
    let binding = allocator.allocate().unwrap();
    let mut original = connector_read_materialization(binding);
    let mut second = original.planner.columns[0].clone();
    second.name = "physical_second".into();
    original.planner.columns.push(second);
    let ScanSource::Sql(source) = &mut original.planner.source;
    source.kind = SqlScanKind::FrozenInputSet {
        version: SqlTableVersionSelector::Snapshot(420),
    };
    let public = TableIdentity::new("ice", "public_schema", "a_view");
    let columns = ["logical_second", "logical_first"].map(|name| SqlViewColumn {
        name: name.into(),
        value_type: FunctionValueType::new(arrow::datatypes::DataType::Int64, true),
    });
    let fields = ["physical_second".to_string(), "order_id".to_string()];
    let projection =
        project_public_mv_storage(original.clone(), &public, &columns, &fields, 420).unwrap();
    assert_eq!(table_binding_id(&projection), binding);
    assert_eq!(projection.catalog.identity, public);
    assert_eq!(projection.catalog.columns[0].name, "logical_second");
    assert_eq!(projection.catalog.columns[1].name, "logical_first");
    assert_eq!(projection.planner.columns, original.planner.columns);
    let ScanSource::Sql(projected) = &projection.planner.source;
    assert_eq!(projected.table.table, "orders");
    assert_eq!(
        projected
            .mv_view
            .as_ref()
            .map(|view| view.storage_ordinals.as_ref()),
        Some([1, 0].as_slice())
    );
    let mut table = projection.planner;
    let ScanSource::Sql(source) = &mut table.source;
    source.display_mv = source.mv_view.take().map(std::sync::Arc::new);
    let scan = crate::planner::payload::PlanScanNode {
        database: "private".into(),
        table,
        alias: None,
        columns: vec![],
        predicates: vec![],
        required_columns: None,
        mv_rewritten_from: None,
    };
    use crate::explain::visibility;
    assert_eq!(visibility::table(&scan), ("ice", "public_schema", "a_view"));
    assert_eq!(
        visibility::column(&scan, "order_id").unwrap(),
        "logical_first"
    );
    assert_eq!(
        visibility::column(&scan, "physical_second").unwrap(),
        "logical_second"
    );
    assert!(visibility::column(&scan, "unknown_helper").is_err());
    assert!(project_public_mv_storage(original, &public, &columns, &fields, 421).is_err());
}

#[test]
fn statistics_facts_copy_only_label_and_columns() {
    let mut allocator = test_binding_allocator();
    let binding = allocator.allocate().expect("binding");
    let materialization = connector_read_materialization(binding);

    let facts = materialization_statistics_facts(&materialization);
    assert_eq!(facts.label(), "ice.analytics.orders");
    assert_eq!(facts.columns().len(), 1);
    assert_eq!(facts.columns()[0].name, "order_id");
}

#[test]
fn time_travel_binding_resolves_parsed_snapshot_and_named_ref() {
    use crate::planner::table::SqlMvReadSelection;

    let metadata = time_travel_metadata();

    let snapshot = resolve_time_travel_snapshot_binding(
        &parsed_time_travel_clause("SELECT id FROM t FOR VERSION AS OF 10"),
        &SqlTimeTravelSelection::SnapshotId(10),
        &metadata,
        "ice.analytics.t",
    )
    .expect("known snapshot resolves");
    assert_eq!(snapshot.snapshot_id(), 10);
    assert_eq!(snapshot.read_selection(), SqlMvReadSelection::Snapshot);
    assert_eq!(
        snapshot.selection(),
        &SqlTimeTravelSelection::SnapshotId(10)
    );

    let named_ref = resolve_time_travel_snapshot_binding(
        &parsed_time_travel_clause("SELECT id FROM t FOR VERSION AS OF 'dev'"),
        &SqlTimeTravelSelection::NamedReference("dev".into()),
        &metadata,
        "ice.analytics.t",
    )
    .expect("known named reference resolves");
    assert_eq!(named_ref.snapshot_id(), 20);
    assert_eq!(named_ref.read_selection(), SqlMvReadSelection::Branch);
    assert_eq!(
        named_ref.selection(),
        &SqlTimeTravelSelection::NamedReference("dev".into())
    );

    let tag = resolve_time_travel_snapshot_binding(
        &parsed_time_travel_clause("SELECT id FROM t FOR VERSION AS OF 'backup'"),
        &SqlTimeTravelSelection::NamedReference("backup".into()),
        &metadata,
        "ice.analytics.t",
    )
    .expect("known tag resolves");
    assert_eq!(tag.snapshot_id(), 20);
    assert_eq!(tag.read_selection(), SqlMvReadSelection::Tag);

    let timestamp = resolve_time_travel_snapshot_binding(
        &parsed_time_travel_clause(
            "SELECT id FROM t FOR TIMESTAMP AS OF TIMESTAMP '2023-11-14 22:13:20.500 UTC'",
        ),
        &SqlTimeTravelSelection::TimestampMillis(1700000000500),
        &metadata,
        "ice.analytics.t",
    )
    .expect("snapshot log resolves timestamp");
    assert_eq!(timestamp.snapshot_id(), 10);
    assert_eq!(timestamp.read_selection(), SqlMvReadSelection::Snapshot);
    assert_eq!(
        timestamp.selection(),
        &SqlTimeTravelSelection::TimestampMillis(1700000000500)
    );
}

#[test]
fn version_request_identity_does_not_depend_on_syntax_spans() {
    let a = parsed_time_travel_clause("SELECT id FROM t FOR VERSION AS OF '10'");
    let b = parsed_time_travel_clause("SELECT id FROM ice.analytics.t FOR VERSION AS OF '10'");
    assert_ne!(a.span, b.span);
    use crate::analyzer::iceberg_ref::version_selection;
    assert_eq!(
        version_selection(&a).unwrap(),
        version_selection(&b).unwrap()
    );
    assert_eq!(
        version_selection(&a).unwrap(),
        SqlTimeTravelSelection::NamedReference("10".into())
    );
}

#[test]
fn time_travel_facts_reject_duplicate_and_unknown_snapshot_links() {
    let Err(duplicate) =
        SqlTimeTravelReferenceMetadataFacts::try_new(vec![10, 10], Vec::new(), Vec::new(), None)
    else {
        panic!("duplicate snapshots must fail closed");
    };
    assert!(duplicate.contains("duplicate snapshot IDs"));

    let Err(unknown_reference) = SqlTimeTravelReferenceMetadataFacts::try_new(
        vec![10],
        Vec::new(),
        vec![
            SqlTimeTravelNamedReferenceFacts::try_new(
                "dev".to_string(),
                SqlTimeTravelReferenceKind::Branch,
                11,
            )
            .expect("nonempty reference name"),
        ],
        None,
    ) else {
        panic!("unknown named-reference snapshot must fail closed");
    };
    assert!(unknown_reference.contains("unknown snapshot"));

    let Err(unknown_current) =
        SqlTimeTravelReferenceMetadataFacts::try_new(vec![10], Vec::new(), Vec::new(), Some(11))
    else {
        panic!("unknown current snapshot must fail closed");
    };
    assert!(unknown_current.contains("current snapshot is not listed"));
}

#[test]
fn time_travel_binding_rejects_unknown_requested_snapshot() {
    let Err(err) = resolve_time_travel_snapshot_binding(
        &parsed_time_travel_clause("SELECT id FROM t FOR VERSION AS OF 999"),
        &SqlTimeTravelSelection::SnapshotId(999),
        &time_travel_metadata(),
        "ice.analytics.t",
    ) else {
        panic!("unknown requested snapshot must fail closed");
    };
    assert!(err.message().contains("snapshot 999 not found"));
}
