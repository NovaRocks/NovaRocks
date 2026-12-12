// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file distributed
// with this work for additional information regarding copyright ownership.
// The ASF licenses this file to you under the Apache License, Version 2.0.

use std::sync::atomic::{AtomicUsize, Ordering};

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
use novarocks_catalog_types::schema::ColumnDef;
use novarocks_connector_types::{ConnectorProviderId, ConnectorTableObjectId};
use novarocks_scalar_types::{CompileControlError, FunctionValueType};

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
fn snapshots_and_named_refs_remain_independent_of_an_mv_for_current() {
    let current = scan("orders", 1, 1, 0);
    let published = publication_scan(&current, "older_current", 10, 101, 1);
    let mut memo = Memo::new();
    let current = scan_group(&mut memo, [published]);
    let fixed_read = |snapshot, output_id, selection, key| {
        let mut fixed = scan("orders", 1, output_id, 0);
        let ScanSource::Sql(source) = &mut fixed.table.source;
        source.kind = SqlScanKind::Data {
            version: SqlTableVersionSelector::Snapshot(snapshot),
        };
        source.set_mv_read_selection(selection, key);
        assert!(ScanChoice::from_scan(&fixed).is_none());
        fixed
    };
    let explicit = |snapshot| {
        (
            snapshot,
            SqlMvReadSelection::Snapshot,
            SqlTimeTravelSelection::SnapshotId(snapshot),
        )
    };
    let branch = |snapshot, name: &str| {
        (
            snapshot,
            SqlMvReadSelection::Branch,
            SqlTimeTravelSelection::NamedReference(name.into()),
        )
    };
    let inputs = [
        explicit(101),
        explicit(102),
        branch(101, "dev"),
        branch(101, "dev"),
        branch(102, "canary"),
    ];
    let mut children = vec![current];
    for (output_id, (snapshot, selection, key)) in (2..).zip(inputs.iter()) {
        let scan = fixed_read(*snapshot, output_id, *selection, key.clone());
        children.push(scan_group(&mut memo, [scan]));
    }
    let root = union_group(&mut memo, children);

    let selected = search(
        &mut memo,
        root,
        &PhysicalPropertySet::any(),
        &OptimizerStatsInput::from_query_stats(&QueryStatsSnapshot::empty()),
        &CostOptions::default(),
        test_optimizer_control(),
    )
    .unwrap();
    assert_eq!(selected.children.len(), inputs.len() + 1);
    assert_eq!(scan_names(&selected)[0], "older_current");
    for (child, (snapshot, selection, key)) in selected.children[1..].iter().zip(inputs) {
        let Operator::PhysicalScan(scan) = &child.op else {
            panic!("expected fixed scan");
        };
        assert_eq!(scan.table.name, "orders");
        let ScanSource::Sql(source) = &scan.table.source;
        assert!(matches!(
            source.kind,
            SqlScanKind::Data {
                version: SqlTableVersionSelector::Snapshot(selected)
            } if selected == snapshot
        ));
        assert_eq!(source.mv_read_selection(), selection);
        assert_eq!(source.mv_read_selection_key(), Some(&key));
    }
}

fn incompatible_rewrite_memo() -> (Memo, GroupId, OptimizerStatsInput) {
    let left = scan("orders", 1, 1, 0);
    let right = scan("orders", 1, 2, 0);
    let historical = publication_scan(&left, "older_left", 10, 101, 1);
    let mut memo = Memo::new();
    let left = scan_group(&mut memo, [left, historical]);
    let right = scan_group(&mut memo, [right]);
    let root = union_group(&mut memo, vec![left, right]);
    let mut stats = QueryStatsSnapshot::empty();
    stats.set_file_bytes(StatsRef::new(0), 100_000);
    stats.set_file_bytes(StatsRef::new(1), 100);
    (memo, root, OptimizerStatsInput::from_query_stats(&stats))
}

struct SearchClock {
    ticks: AtomicUsize,
    stop_at: usize,
    failure: CompileControlError,
}

impl PureCompileControl for SearchClock {
    fn checkpoint(&self, _: CompilePhase, _: u32) -> Result<(), CompileControlError> {
        if self.ticks.fetch_add(1, Ordering::Relaxed) >= self.stop_at {
            return Err(self.failure.clone());
        }
        Ok(())
    }
}

#[test]
fn search_restores_the_original_scans_with_the_same_control() {
    let (mut memo, root, stats) = incompatible_rewrite_memo();
    let required = PhysicalPropertySet::any();
    let costs = CostOptions::default();
    let clock = SearchClock {
        ticks: AtomicUsize::new(0),
        stop_at: usize::MAX,
        failure: CompileControlError::DeadlineExceeded,
    };
    let initial = best_plan(
        &mut memo,
        root,
        &required,
        &stats,
        &costs,
        &clock,
        ScanRestrictions::default(),
    )
    .unwrap()
    .unwrap();
    assert_eq!(scan_names(&initial.tree), ["older_left", "orders"]);
    assert!(conflict(&initial.tree, &clock).unwrap().is_some());
    // Include the checkpoint that search makes before inspecting its winner.
    let first_reselection_tick = clock.ticks.load(Ordering::Relaxed) + 1;
    let control = test_optimizer_control();
    let selected = search(&mut memo, root, &required, &stats, &costs, control).unwrap();
    assert_eq!(scan_names(&selected), ["orders", "orders"]);
    assert!(conflict(&selected, control).unwrap().is_none());
    for (child, output_id) in selected.children.iter().zip([1, 2]) {
        let Operator::PhysicalScan(scan) = &child.op else {
            panic!("expected original scan");
        };
        let ScanSource::Sql(source) = &scan.table.source;
        assert_eq!(source.binding, SqlTableBindingId::new_for_test(1));
        assert_eq!(source.mv_read_selection(), SqlMvReadSelection::Current);
        assert!(source.mv_read_selection_key().is_none());
        assert_eq!(scan.columns[0].column_id, ColumnId(output_id));
        assert_eq!(scan.stats_ref, Some(StatsRef::new(0)));
        assert!(scan.mv_rewritten_from.is_none());
    }

    for (failure, expected) in [
        (
            CompileControlError::DeadlineExceeded,
            SqlCompileError::DeadlineExceeded,
        ),
        (CompileControlError::Cancelled, SqlCompileError::Cancelled),
        (
            CompileControlError::ResourceExhausted,
            SqlCompileError::ResourceExhausted,
        ),
    ] {
        let (mut memo, root, stats) = incompatible_rewrite_memo();
        let control = SearchClock {
            ticks: AtomicUsize::new(0),
            stop_at: first_reselection_tick,
            failure,
        };
        assert_eq!(
            search(&mut memo, root, &required, &stats, &costs, &control).unwrap_err(),
            expected
        );
        assert_eq!(
            control.ticks.load(Ordering::Relaxed),
            first_reselection_tick + 1
        );
    }
}
