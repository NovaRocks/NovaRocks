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

//! Check private column requirements and child projections in the pruning rule.

use super::*;
use crate::analysis::OutputColumn;
use crate::common::LiteralValue;
use crate::optimizer::operator::ValuesOp;
use crate::optimizer::scalar::{HashableLiteral, ScalarArena, ScalarId};
use arrow::datatypes::DataType;
use std::cell::RefCell;
use std::collections::HashSet;
use std::rc::Rc;

fn column(id: u32) -> OutputColumn {
    OutputColumn {
        column_id: ColumnId(id),
        name: format!("c{id}"),
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Utf8, true),
        is_internal: false,
    }
}
fn literal(arena: &mut ScalarArena, text: &str) -> ScalarId {
    arena.intern(
        ScalarNode::Literal(HashableLiteral(LiteralValue::String(text.into()))),
        novarocks_scalar_types::FunctionValueType::new(DataType::Utf8, false),
    )
}
fn context(arena: ScalarArena) -> RewriteContext<'static> {
    let mut ctx = RewriteContext::for_query(Vec::<String>::new());
    ctx.set_scalar_arena(Rc::new(RefCell::new(arena)));
    ctx
}
fn values(rows: Vec<Vec<ScalarId>>, needed: &[u32]) -> OptExpr {
    OptExpr {
        op: Operator::LogicalValues(ValuesOp {
            columns: (1..=rows[0].len() as u32).map(column).collect(),
            rows,
        }),
        children: vec![],
        required_output_columns: Some(
            needed
                .iter()
                .map(|id| ColumnId(*id))
                .collect::<HashSet<_>>(),
        ),
    }
}
fn rewrite(expr: OptExpr, ctx: &mut RewriteContext) -> OptExpr {
    let RewriteResult::Changed(rewritten) = PruneValuesColumns.apply(expr, ctx).unwrap() else {
        panic!("expected compact VALUES")
    };
    rewritten
}

#[test]
fn catalog_values_lift_only_identical_literals_and_preserve_duplicate_rows() {
    let mut arena = ScalarArena::new();
    let catalog = literal(&mut arena, "catalog");
    let schema_a = literal(&mut arena, "a");
    let schema_b = literal(&mut arena, "b");
    let table = literal(&mut arena, "table");
    let rows = vec![
        vec![catalog, schema_a, table],
        vec![catalog, schema_a, table],
        vec![catalog, schema_b, table],
    ];
    let mut ctx = context(arena);
    let rewritten = rewrite(values(rows, &[1, 2]), &mut ctx);
    let Operator::LogicalProject(project) = rewritten.op else {
        panic!("expected lifted constants")
    };
    assert_eq!(
        project
            .items
            .iter()
            .map(|item| item.output_column_id)
            .collect::<Vec<_>>(),
        vec![ColumnId(1), ColumnId(2)]
    );
    let arena_rc = ctx.scalar_arena();
    let arena = arena_rc.borrow();
    assert_eq!(arena.data_type(project.items[0].expr), &DataType::Utf8);
    assert!(arena.nullable(project.items[0].expr));
    assert!(matches!(
        arena.node(project.items[0].expr),
        ScalarNode::Literal(_)
    ));
    let Operator::LogicalValues(source) = &rewritten.children[0].op else {
        panic!("expected VALUES source")
    };
    assert_eq!(source.columns.len(), 1);
    assert_eq!(source.columns[0].column_id, ColumnId(2));
    assert_eq!(
        source.rows,
        vec![vec![schema_a], vec![schema_a], vec![schema_b]]
    );
}

#[test]
fn count_only_keeps_one_cell_per_row_in_an_all_constant_relation() {
    let mut arena = ScalarArena::new();
    let cell = literal(&mut arena, "same");
    let mut ctx = context(arena);
    let rewritten = rewrite(values(vec![vec![cell, cell]; 3], &[]), &mut ctx);
    let Operator::LogicalValues(source) = rewritten.op else {
        panic!("expected VALUES source")
    };
    assert_eq!(source.columns.len(), 1);
    assert_eq!(source.rows, vec![vec![cell]; 3]);
}

#[test]
fn unused_nonliteral_cells_are_preserved_for_runtime_validation() {
    let mut arena = ScalarArena::new();
    let a = literal(&mut arena, "a");
    let b = literal(&mut arena, "b");
    let bad_cast = arena.intern(
        ScalarNode::Cast {
            cast_mode: None,
            child: a,
            target: DataType::Int64,
            decimal_overflow_policy: novarocks_scalar_types::DecimalOverflowPolicy::ReportError,
        },
        novarocks_scalar_types::FunctionValueType::new(DataType::Int64, true),
    );
    let mut ctx = context(arena);
    let mut input = values(vec![vec![a, a, bad_cast], vec![a, b, bad_cast]], &[2]);
    let Operator::LogicalValues(source) = &mut input.op else {
        unreachable!()
    };
    source.columns[2].value_type =
        novarocks_scalar_types::FunctionValueType::try_with_logical_type(
            DataType::Int64,
            source.columns[2].value_type.nullable(),
            source.columns[2].value_type.logical_type(),
        )
        .unwrap();
    let rewritten = rewrite(input, &mut ctx);
    let Operator::LogicalValues(source) = rewritten.op else {
        panic!("expected VALUES source")
    };
    assert_eq!(
        source
            .columns
            .iter()
            .map(|column| column.column_id)
            .collect::<Vec<_>>(),
        vec![ColumnId(2), ColumnId(3)]
    );
    assert_eq!(source.rows, vec![vec![a, bad_cast], vec![b, bad_cast]]);
}
