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

//! Check which scan columns remain after applying parent requirements.

use super::*;
use crate::analysis::OutputColumn;
use crate::column_id::ColumnId;
use crate::optimizer::operator::{Operator, ScanOp};
use crate::optimizer::opt_expr::OptExpr;
use crate::optimizer::rewrite::context::{RewriteConsumer, RewriteContext};
use crate::optimizer::scalar::{self, ScalarArena, ScalarNode};
use crate::planner::table::TableDef;
use arrow::datatypes::DataType;
use novarocks_catalog_types::schema::ColumnDef;
use std::cell::RefCell;
use std::collections::HashSet;
use std::rc::Rc;

fn make_scan(cols: &[(&str, ColumnId)]) -> ScanOp {
    let table = TableDef {
        name: "t".to_string(),
        columns: cols
            .iter()
            .map(|(name, _)| ColumnDef {
                name: name.to_string(),
                data_type: DataType::Int32,
                nullable: false,
                write_default: None,
                logical_type: None,
            })
            .collect(),
        iceberg_row_lineage_metadata_columns: vec![],
        source: crate::compiler::mv_rewrite::test_scan_source(
            crate::planner::table::SqlScanKind::ConnectorRead,
        ),
    };
    ScanOp {
        database: "db".to_string(),
        table,
        alias: None,
        stats_ref: None,
        columns: cols
            .iter()
            .map(|(name, id)| OutputColumn {
                column_id: *id,
                name: name.to_string(),
                value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int32, false),

                is_internal: false,
            })
            .collect(),
        predicates: vec![],
        required_columns: None,
        mv_rewritten_from: None,
    }
}

fn scan_expr(scan: ScanOp, required_output_columns: Option<HashSet<ColumnId>>) -> OptExpr {
    OptExpr {
        op: Operator::LogicalScan(scan),
        children: vec![],
        required_output_columns,
    }
}

fn ctx_with_arena() -> RewriteContext<'static> {
    let mut ctx = RewriteContext::new(
        RewriteConsumer::Query,
        crate::optimizer::options::SessionOptimizerSettings::default(),
        novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
        crate::optimizer::rewrite::context::unbounded_rewrite_test_control(),
    );
    let arena = Rc::new(RefCell::new(ScalarArena::new()));
    ctx.set_scalar_arena(arena);
    ctx
}

#[test]
fn prune_scan_filters_to_needed_subset() {
    let id_a = ColumnId::new_for_test(1);
    let id_b = ColumnId::new_for_test(2);
    let id_c = ColumnId::new_for_test(3);

    let scan = make_scan(&[("a", id_a), ("b", id_b), ("c", id_c)]);
    // Tag: only column b needed.
    let mut needed = HashSet::new();
    needed.insert(id_b);

    let expr = scan_expr(scan, Some(needed));
    let rule = PruneScanColumns;
    let mut ctx = ctx_with_arena();
    let result = rule.apply(expr, &mut ctx).unwrap();

    let changed = match result {
        RewriteResult::Changed(p) => p,
        other => panic!("expected Changed, got {:?}", other),
    };
    let Operator::LogicalScan(pruned) = &changed.op else {
        panic!("expected Scan");
    };

    let req = pruned
        .required_columns
        .as_ref()
        .expect("required_columns must be set");
    assert_eq!(req.len(), 1);
    assert_eq!(req[0], id_b);
}

#[test]
fn prune_scan_noop_when_required_output_columns_is_none() {
    let id_a = ColumnId::new_for_test(1);
    let scan = make_scan(&[("a", id_a)]);
    // No Phase-1 tag (None).

    let expr = scan_expr(scan, None);
    let rule = PruneScanColumns;
    let mut ctx = ctx_with_arena();
    let result = rule.apply(expr, &mut ctx).unwrap();

    assert!(
        matches!(result, RewriteResult::Unchanged),
        "must be no-op when required_output_columns is None"
    );
}

#[test]
fn prune_scan_includes_predicate_columns() {
    // needed = {a}, but there's a predicate referencing b.
    // After pruning: required_columns should include both a and b.
    let id_a = ColumnId::new_for_test(1);
    let id_b = ColumnId::new_for_test(2);
    let id_c = ColumnId::new_for_test(3);

    let mut scan = make_scan(&[("a", id_a), ("b", id_b), ("c", id_c)]);

    // Build a scalar predicate: b > 0 (referencing id_b).
    let mut arena = ScalarArena::new();
    let col_b = arena.intern(
        ScalarNode::ColumnRef(id_b),
        novarocks_scalar_types::FunctionValueType::new(DataType::Int32, false),
    );
    let zero = arena.intern(
        ScalarNode::Literal(scalar::HashableLiteral(crate::analysis::LiteralValue::Int(
            0,
        ))),
        novarocks_scalar_types::FunctionValueType::new(DataType::Int32, false),
    );
    let pred = arena.test_intern_operator(
        crate::analysis::BinOp::Gt,
        col_b,
        zero,
        novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
    );
    scan.predicates.push(pred);

    let mut needed = HashSet::new();
    needed.insert(id_a);

    let expr = scan_expr(scan, Some(needed));
    let rule = PruneScanColumns;

    let mut ctx = RewriteContext::new(
        RewriteConsumer::Query,
        crate::optimizer::options::SessionOptimizerSettings::default(),
        novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
        crate::optimizer::rewrite::context::unbounded_rewrite_test_control(),
    );
    ctx.set_scalar_arena(Rc::new(RefCell::new(arena)));
    let result = rule.apply(expr, &mut ctx).unwrap();

    let changed = match result {
        RewriteResult::Changed(p) => p,
        _ => panic!("expected Changed"),
    };
    let Operator::LogicalScan(pruned) = &changed.op else {
        panic!("expected Scan");
    };

    let req = pruned
        .required_columns
        .as_ref()
        .expect("required_columns must be set");
    let req_set: HashSet<ColumnId> = req.iter().copied().collect();
    assert!(req_set.contains(&id_a), "a must be kept (in needed)");
    assert!(
        req_set.contains(&id_b),
        "b must be kept (predicate reference)"
    );
    assert!(!req_set.contains(&id_c), "c not needed");
}

#[test]
fn prune_scan_preserves_internal_columns() {
    let id_a = ColumnId::new_for_test(1);
    let id_b = ColumnId::new_for_test(2);
    let id_internal = ColumnId::new_for_test(3);

    let mut scan = make_scan(&[("a", id_a), ("b", id_b), ("__change_op", id_internal)]);
    scan.columns
        .iter_mut()
        .find(|col| col.name == "__change_op")
        .expect("internal column exists")
        .is_internal = true;

    let mut needed = HashSet::new();
    needed.insert(id_a);

    let rule = PruneScanColumns;
    let mut ctx = ctx_with_arena();
    let result = rule.apply(scan_expr(scan, Some(needed)), &mut ctx).unwrap();

    let changed = match result {
        RewriteResult::Changed(p) => p,
        _ => panic!("expected Changed"),
    };
    let Operator::LogicalScan(pruned) = &changed.op else {
        panic!("expected Scan");
    };

    let req = pruned
        .required_columns
        .as_ref()
        .expect("required_columns must be set");
    let req_set: HashSet<ColumnId> = req.iter().copied().collect();
    assert!(req_set.contains(&id_a), "requested column must be kept");
    assert!(
        req_set.contains(&id_internal),
        "internal column must be preserved"
    );
    assert!(
        !req_set.contains(&id_b),
        "ordinary unrequested column is pruned"
    );
}

#[test]
fn prune_scan_names_one_column_for_a_row_count_read() {
    // Counting rows needs no value, but reading them needs a column.
    let id_a = ColumnId::new_for_test(1);
    let id_b = ColumnId::new_for_test(2);

    let scan = make_scan(&[("a", id_a), ("b", id_b)]);

    let expr = scan_expr(scan, Some(HashSet::new()));
    let rule = PruneScanColumns;
    let mut ctx = ctx_with_arena();
    let result = rule.apply(expr, &mut ctx).unwrap();

    let changed = match result {
        RewriteResult::Changed(p) => p,
        _ => panic!("expected Changed"),
    };
    let Operator::LogicalScan(pruned) = &changed.op else {
        panic!("expected Scan");
    };

    let req = pruned
        .required_columns
        .as_ref()
        .expect("required_columns must be set");
    // Counting rows needs no value, but reading them needs a column: the
    // scan source has an assignment per column and none to read from
    // otherwise. One column is named, not all of them.
    assert_eq!(req.len(), 1, "a row-count read still names one column");
}

#[test]
fn row_count_uses_fresh_internal_column_only_when_values_are_unneeded() {
    use crate::planner::table::ScanSource;
    let factory = Rc::new(RefCell::new(crate::column_id::ColumnRefFactory::new()));
    let id = factory.borrow_mut().create(
        None,
        "x".into(),
        novarocks_scalar_types::FunctionValueType::new(DataType::Int32, false),
    );
    for needed in [HashSet::new(), HashSet::from([id])] {
        let mut scan = make_scan(&[("x", id)]);
        let ScanSource::Sql(source) = &mut scan.table.source;
        source.row_count_column = Some("$rows".into());
        let mut ctx = ctx_with_arena();
        ctx.set_column_ref_factory(factory.clone());
        let result = PruneScanColumns
            .apply(scan_expr(scan, Some(needed.clone())), &mut ctx)
            .unwrap();
        let RewriteResult::Changed(expr) = result else {
            panic!()
        };
        let Operator::LogicalScan(scan) = expr.op else {
            panic!()
        };
        let outputs = scan.required_columns.unwrap();
        assert_eq!(outputs.len(), 1);
        assert_eq!(scan.table.columns.len(), 1);
        assert_eq!(outputs[0] == id, !needed.is_empty());
        if needed.is_empty() {
            assert!(scan.columns[1].is_internal);
            assert_eq!(outputs[0], scan.columns[1].column_id);
        }
    }
}
