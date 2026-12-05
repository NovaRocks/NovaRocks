// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file distributed
// with this work for additional information regarding copyright ownership.
// The ASF licenses this file to you under the Apache License, Version 2.0.

use super::*;
use crate::column_id::ColumnId;
use crate::common::OutputColumn;
use crate::compiler::{
    SqlMvRelationOccurrenceId, SqlMvRewritePublicationInput, SqlMvRewritePublicationRelation,
};
use crate::optimizer::memo::{LogicalProperties, MExpr};
use crate::optimizer::operator::UnionOp;
use crate::optimizer::stats_input::{QueryStatsSnapshot, StatsRef};
use crate::optimizer::test_optimizer_control;
use crate::planner::payload::MvRewriteSelection;
use crate::planner::table::{SqlScanSource, SqlTableIdentity, SqlTableVersionSelector, TableDef};
use crate::planning::catalog::SqlTimeTravelSelection;
use arrow::datatypes::DataType;
use bytes::Bytes;
use novarocks_spi::connector::{ConnectorProviderId, ConnectorTableObjectId};
use novarocks_type_contract::FunctionValueType;
use novarocks_types::schema::ColumnDef;

fn column(id: u32) -> OutputColumn {
    OutputColumn {
        column_id: ColumnId(id),
        name: "value".into(),
        value_type: FunctionValueType::new(DataType::Int64, false),
        is_internal: false,
    }
}

fn scan(name: &str, binding: u32, output_id: u32, stats: u32) -> ScanOp {
    ScanOp {
        database: "sales".into(),
        table: TableDef {
            name: name.into(),
            columns: vec![ColumnDef {
                name: "value".into(),
                data_type: DataType::Int64,
                nullable: false,
                write_default: None,
                logical_type: None,
            }],
            iceberg_row_lineage_metadata_columns: Vec::new(),
            source: ScanSource::Sql(SqlScanSource::new(
                SqlTableBindingId::new_for_test(binding),
                SqlTableIdentity {
                    catalog: "ice".into(),
                    namespace: "sales".into(),
                    table: name.into(),
                },
                SqlScanKind::Data {
                    version: SqlTableVersionSelector::Current,
                },
            )),
        },
        alias: None,
        stats_ref: Some(StatsRef::new(stats)),
        columns: vec![column(output_id)],
        predicates: Vec::new(),
        required_columns: None,
        mv_rewritten_from: None,
    }
}

fn revision(object: &'static [u8], snapshot: i64) -> ConnectorExactSemanticRevision {
    ConnectorExactSemanticRevision::try_from_table_object_and_snapshot(
        ConnectorProviderId::parse("iceberg").unwrap(),
        &ConnectorTableObjectId::try_new(Bytes::from_static(object)).unwrap(),
        Some(snapshot),
    )
    .unwrap()
}

fn publication_scan(
    original: &ScanOp,
    name: &str,
    publication: u8,
    endpoint: i64,
    stats: u32,
) -> ScanOp {
    let ScanSource::Sql(original_source) = &original.table.source;
    let occurrence =
        SqlScanOccurrence::from_scan(original_source.binding, &original.columns).unwrap();
    let definition_occurrence = SqlMvRelationOccurrenceId::new(1);
    let input = SqlMvRewritePublicationInput::try_new(
        definition_occurrence,
        SqlMvRewritePublicationRelation::new(
            "ice.sales.orders".into(),
            revision(b"orders", endpoint),
        )
        .unwrap(),
    )
    .unwrap()
    .with_original_binding(original_source.binding);

    let mut replacement = scan(
        name,
        u32::from(publication) + 1,
        original.columns[0].column_id.0,
        stats,
    );
    replacement.mv_rewritten_from = Some(MvRewriteSelection::selected(
        name.into(),
        [publication; 16],
        [2; 32],
        [3; 32],
        [4; 32],
        "test-publication".into(),
        vec![(occurrence, definition_occurrence)],
        vec![input],
        SqlMvRewritePublicationRelation::new(format!("ice.sales.{name}"), revision(b"storage", 80))
            .unwrap(),
    ));
    replacement
}

fn scan_group(memo: &mut Memo, scans: impl IntoIterator<Item = ScanOp>) -> GroupId {
    let mut scans = scans.into_iter();
    let first = scans.next().expect("base physical scan");
    let output = first.columns.clone();
    let group = memo.new_group(MExpr {
        id: memo.next_expr_id(),
        op: Operator::PhysicalScan(first),
        children: Vec::new(),
    });
    memo.groups[group].logical_props = Some(LogicalProperties::new(output, 100.0));
    for scan in scans {
        memo.add_expr_to_group(
            group,
            MExpr {
                id: memo.next_expr_id(),
                op: Operator::PhysicalScan(scan),
                children: Vec::new(),
            },
        );
    }
    group
}

fn union_group(memo: &mut Memo, children: Vec<GroupId>) -> GroupId {
    let output = vec![column(100)];
    let op = UnionOp {
        all: true,
        output_columns: output.clone(),
        child_output_columns: children
            .iter()
            .map(|&child| {
                memo.groups[child]
                    .logical_props
                    .as_ref()
                    .unwrap()
                    .output_columns
                    .clone()
            })
            .collect(),
    };
    let root = memo.new_group(MExpr {
        id: memo.next_expr_id(),
        op: Operator::PhysicalUnion(op),
        children,
    });
    memo.groups[root].logical_props = Some(LogicalProperties::new(output, 200.0));
    root
}

fn scan_names(tree: &OptimizedOperatorNode) -> Vec<&str> {
    if let Operator::PhysicalScan(scan) = &tree.op {
        return vec![scan.table.name.as_str()];
    }
    tree.children.iter().flat_map(scan_names).collect()
}

#[test]
fn search_replaces_only_the_member_needed_to_keep_a_compatible_materialization_pair() {
    let left = scan("orders", 1, 1, 0);
    let right = scan("orders", 1, 2, 0);
    let older_left = publication_scan(&left, "older_left", 10, 101, 1);
    let newer_right = publication_scan(&right, "newer_right", 11, 102, 2);
    let older_right = publication_scan(&right, "older_right", 12, 101, 3);
    let mut memo = Memo::new();
    let left = scan_group(&mut memo, [left, older_left]);
    let right = scan_group(&mut memo, [right, newer_right, older_right]);
    let root = union_group(&mut memo, vec![left, right]);
    let mut stats = QueryStatsSnapshot::empty();
    for (reference, bytes) in [(0, 100_000), (1, 100), (2, 50), (3, 200)] {
        stats.set_file_bytes(StatsRef::new(reference), bytes);
    }
    let stats = OptimizerStatsInput::from_query_stats(&stats);
    let required = PhysicalPropertySet::any();
    let costs = CostOptions::default();
    let control = test_optimizer_control();

    let cheapest = best_plan(
        &mut memo,
        root,
        &required,
        &stats,
        &costs,
        control,
        ScanRestrictions::default(),
    )
    .unwrap()
    .unwrap();
    assert_eq!(scan_names(&cheapest.tree), ["older_left", "newer_right"]);
    assert!(conflict(&cheapest.tree, control).unwrap().is_some());

    let selected = search(&mut memo, root, &required, &stats, &costs, control).unwrap();
    assert_eq!(scan_names(&selected), ["older_left", "older_right"]);
    assert!(conflict(&selected, control).unwrap().is_none());
}

#[test]
fn explicit_snapshots_remain_independent_of_an_mv_for_the_current_selection() {
    let current = scan("orders", 1, 1, 0);
    let published = publication_scan(&current, "older_current", 10, 101, 1);
    let mut memo = Memo::new();
    let current = scan_group(&mut memo, [published]);
    let fixed_read = |snapshot, output_id| {
        let mut fixed = scan("orders", 1, output_id, 0);
        let ScanSource::Sql(source) = &mut fixed.table.source;
        source.kind = SqlScanKind::Data {
            version: SqlTableVersionSelector::Snapshot(snapshot),
        };
        source.set_mv_read_selection(
            SqlMvReadSelection::Snapshot,
            SqlTimeTravelSelection::SnapshotId(snapshot),
        );
        assert!(ScanChoice::from_scan(&fixed).is_none());
        fixed
    };
    let fixed_101 = scan_group(&mut memo, [fixed_read(101, 2)]);
    let fixed_102 = scan_group(&mut memo, [fixed_read(102, 3)]);
    let root = union_group(&mut memo, vec![current, fixed_101, fixed_102]);

    let selected = search(
        &mut memo,
        root,
        &PhysicalPropertySet::any(),
        &OptimizerStatsInput::from_query_stats(&QueryStatsSnapshot::empty()),
        &CostOptions::default(),
        test_optimizer_control(),
    )
    .unwrap();
    assert_eq!(scan_names(&selected), ["older_current", "orders", "orders"]);
    let selected_endpoints = selected.children[1..]
        .iter()
        .map(|child| {
            let Operator::PhysicalScan(scan) = &child.op else {
                panic!("expected fixed scan")
            };
            let ScanSource::Sql(source) = &scan.table.source;
            source.mv_read_selection_key().cloned().unwrap()
        })
        .collect::<Vec<_>>();
    assert_eq!(
        selected_endpoints,
        [
            SqlTimeTravelSelection::SnapshotId(101),
            SqlTimeTravelSelection::SnapshotId(102)
        ]
    );
}
