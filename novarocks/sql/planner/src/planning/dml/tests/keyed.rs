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

use super::{column, merge_clauses, mor_match_producer, mor_test_layout};
use crate::analysis::LiteralValue;
use crate::column_id::ColumnId;
use crate::optimizer::{
    OptimizedOperatorNode,
    operator::Operator,
    scalar::{HashableLiteral, ScalarNode},
};
use crate::planning::dml::{
    DmlChangeStreamKind, DmlMatchLayout, DmlMergeClause, DmlPreExpandKeyedAssert,
    build_dml_change_events,
};
use arrow::datatypes::DataType;
use novarocks_connector_types::ConnectorRowMutationEffect as Effect;
use novarocks_scalar_types::FunctionValueType;

fn keyed_producer(
    clauses: Vec<DmlMergeClause>,
    assertion: &mut Option<DmlPreExpandKeyedAssert>,
) -> OptimizedOperatorNode {
    let merge = assertion.is_some();
    let mut input = mor_match_producer();
    for (slot, column) in input.output_columns.iter_mut().take(2).enumerate() {
        column.name = format!("original_key_{slot}");
        column.value_type = FunctionValueType::new(DataType::BinaryView, merge);
    }
    let Operator::PhysicalValues(values) = &mut input.op else {
        unreachable!()
    };
    values.columns = input.output_columns.clone();
    let layout = DmlMatchLayout {
        action: merge.then_some(3),
        row_id: None,
        ..mor_test_layout()
    };
    build_dml_change_events(
        DmlChangeStreamKind::Keyed {
            keys: 2,
            layout,
            target_columns: vec![column("__nr_clause")],
            clauses,
        },
        input,
        &crate::compiler::SqlCompileControl::unbounded(),
        sql_catalog![Value],
        assertion,
    )
    .unwrap()
}

#[test]
fn keyed_update_and_delete_keep_both_old_keys_in_a_single_event() {
    for effect in [Effect::Replace, Effect::Delete] {
        let producer = keyed_producer(
            vec![DmlMergeClause {
                effect,
                values: vec![],
            }],
            &mut None,
        );
        let Operator::PhysicalChangeEventExpand(expand) = &producer.op else {
            unreachable!()
        };
        assert!(expand.old_row_selection.is_none());
        let [event] = expand.events.as_slice() else {
            panic!("one event per old row")
        };
        assert_eq!(event.effect, effect);
        assert!(event.predicate.is_none());
        let arena = producer.execution_props.scalar_arena.as_deref().unwrap();
        let assignment = |ordinal: usize| {
            event
                .assignments
                .iter()
                .find(|a| a.output_column_id == producer.output_columns[ordinal].column_id)
                .map(|a| arena.node(a.expr.unwrap()))
        };
        if effect == Effect::Replace {
            assert!(matches!(
                assignment(0),
                Some(ScalarNode::ColumnRef(ColumnId(6)))
            ));
        } else {
            assert!(assignment(0).is_none());
        }
        assert!(matches!(
            assignment(1),
            Some(ScalarNode::ColumnRef(ColumnId(1)))
        ));
        assert!(matches!(
            assignment(2),
            Some(ScalarNode::ColumnRef(ColumnId(2)))
        ));
        assert!(matches!(
            assignment(3),
            Some(ScalarNode::Literal(HashableLiteral(LiteralValue::Int(1))))
        ));
    }
}

#[test]
fn keyed_merge_uses_clause_identity_and_checks_matched_rows_before_filtering() {
    let mut clauses = merge_clauses(Some(5), true, true);
    clauses.insert(
        0,
        DmlMergeClause {
            effect: Effect::Replace,
            values: vec![(0, 4)],
        },
    );
    let mut assertion = Some(DmlPreExpandKeyedAssert {
        partition_key_count: Some(2),
        declared_violation: None,
        applicability_output_ordinal: None,
        key_columns: vec![(0, "key1".into()), (1, "key2".into()), (3, "action".into())],
        message_prefix: "duplicate MERGE target".into(),
    });
    let producer = keyed_producer(clauses, &mut assertion);
    let columns = &producer.output_columns;
    assert_eq!(columns[0].name, "__nr_clause");
    assert_eq!(columns[1].name, "original_key_0");
    assert_eq!(columns[2].name, "original_key_1");
    assert_ne!(columns[0].name, columns[3].name);
    assert_eq!(
        columns
            .iter()
            .map(|c| c.value_type.data_type().clone())
            .collect::<Vec<_>>(),
        [
            DataType::Int64,
            DataType::BinaryView,
            DataType::BinaryView,
            DataType::Int64,
            DataType::Int8
        ]
    );
    let Operator::PhysicalProject(project) = &producer.children[0].op else {
        panic!("matched rows must reach the assertion even if the selected action is zero")
    };
    let assertion = assertion.unwrap();
    let applies = assertion.applicability_output_ordinal.unwrap();
    let arena = producer.execution_props.scalar_arena.as_deref().unwrap();
    let ScalarNode::IsNull {
        child,
        negated: true,
    } = arena.node(project.items[applies].expr)
    else {
        panic!("only unmatched source rows bypass the assertion")
    };
    assert!(matches!(
        arena.node(*child),
        ScalarNode::ColumnRef(ColumnId(1))
    ));
    let mut physical = crate::planner::optimizer_bridge::to_physical_plan(
        &producer,
        crate::optimizer::test_optimizer_control(),
    )
    .unwrap();
    crate::planner::pipeline::insert_pre_expand_keyed_assert(
        &mut physical,
        &crate::planner::physical::PreExpandKeyedAssertSpec {
            partition_key_count: assertion.partition_key_count,
            declared_violation: assertion.declared_violation,
            applicability_output_ordinal: assertion.applicability_output_ordinal,
            key_columns: assertion.key_columns,
            message_prefix: assertion.message_prefix,
        },
    )
    .unwrap();
    let crate::planner::physical::PhysicalPlanKind::AssertOneRow(assertion) =
        &physical.children[0].kind
    else {
        panic!("keyed assertion must precede event selection")
    };
    assert_eq!(assertion.group_key_column_ids, [1, 2, 4].map(ColumnId));
    assert_eq!(
        assertion.partition_keys.as_deref(),
        Some([ColumnId(1), ColumnId(2)].as_slice())
    );
    assert!(assertion.applicability_column_id.is_some());
    let Operator::PhysicalChangeEventExpand(expand) = &producer.op else {
        unreachable!()
    };
    assert_eq!(expand.effect_column_id, columns[4].column_id);
    assert!(expand.old_row_selection.is_none());
    assert_eq!(expand.events.len(), 4);
    for (index, event) in expand.events.iter().enumerate() {
        let Some((crate::common::BinOp::Eq, [left, right])) =
            crate::common::binary_operator::scalar_comparison(arena, event.predicate.unwrap())
        else {
            panic!("expected a predicate on the selected clause")
        };
        assert!(matches!(
            arena.node(left),
            ScalarNode::ColumnRef(ColumnId(4))
        ));
        assert!(
            matches!(arena.node(right), ScalarNode::Literal(HashableLiteral(LiteralValue::Int(n))) if *n == index as i64 + 1)
        );
        let expression = |ordinal: usize| {
            event
                .assignments
                .iter()
                .find(|a| a.output_column_id == columns[ordinal].column_id)
                .and_then(|a| a.expr)
        };
        assert_eq!(expression(3), Some(right));
        assert_eq!(expression(1).is_some(), event.effect != Effect::Insert);
        assert_eq!(expression(2).is_some(), event.effect != Effect::Insert);
        assert_eq!(
            expression(0).map(|id| arena.node(id)).map(|node| {
                let ScalarNode::ColumnRef(id) = node else {
                    panic!("expected projected value")
                };
                id.0
            }),
            [Some(5), Some(6), None, Some(7)][index]
        );
    }
}
