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

//! Check which filters of a subtree hold for each row it produces.

// The input is an unmemoized plan, which only this crate can build.

use super::*;
use crate::common::{BinOp, LiteralValue, OutputColumn};
use crate::optimizer::operator::{
    AggregateOutputLayout, FilterOp, LogicalAggregateOp, LogicalJoinOp, ProjectOp,
    ScalarProjectItem, ScanOp,
};
use crate::optimizer::scalar::HashableLiteral;
use crate::planner::table::TableDef;
use arrow::datatypes::DataType;
use novarocks_scalar_types::{
    CompileControlError, CompilePhase, DecimalOverflowPolicy, FunctionValueType,
};

fn id(id: u32) -> ColumnId {
    ColumnId::new_for_test(id)
}

fn output(column: u32, data_type: DataType) -> OutputColumn {
    OutputColumn {
        column_id: id(column),
        name: format!("c{column}"),
        value_type: FunctionValueType::new(data_type, true),
        is_internal: false,
    }
}

fn column(arena: &mut ScalarArena, column: u32, data_type: DataType) -> ScalarId {
    arena.intern(
        ScalarNode::ColumnRef(id(column)),
        FunctionValueType::new(data_type, true),
    )
}

fn compare(arena: &mut ScalarArena, op: BinOp, left: ScalarId, right: ScalarId) -> ScalarId {
    arena.test_intern_operator(op, left, right, DecimalOverflowPolicy::OutputNull)
}

fn columns_equal(arena: &mut ScalarArena, left: u32, right: u32) -> ScalarId {
    let left = column(arena, left, DataType::Int64);
    let right = column(arena, right, DataType::Int64);
    compare(arena, BinOp::Eq, left, right)
}

fn int(arena: &mut ScalarArena, value: i64) -> ScalarId {
    arena.intern(
        ScalarNode::Literal(HashableLiteral(LiteralValue::Int(value))),
        FunctionValueType::new(DataType::Int64, false),
    )
}

fn column_is(arena: &mut ScalarArena, target: u32, value: i64) -> ScalarId {
    let target = column(arena, target, DataType::Int64);
    let value = int(arena, value);
    compare(arena, BinOp::Eq, target, value)
}

fn scan_of(data_type: DataType, columns: &[u32], predicates: Vec<ScalarId>) -> OptExpr {
    OptExpr::leaf(Operator::LogicalScan(ScanOp {
        database: "db".into(),
        table: TableDef {
            name: "t".into(),
            columns: vec![],
            iceberg_row_lineage_metadata_columns: vec![],
            source: crate::compiler::mv_rewrite::test_scan_source(
                crate::planner::table::SqlScanKind::ConnectorRead,
            ),
        },
        alias: None,
        stats_ref: None,
        columns: columns
            .iter()
            .map(|&column| output(column, data_type.clone()))
            .collect(),
        predicates,
        required_columns: None,
        mv_rewritten_from: None,
    }))
}

fn scan(columns: &[u32], predicates: Vec<ScalarId>) -> OptExpr {
    scan_of(DataType::Int64, columns, predicates)
}

fn filter(predicate: ScalarId, input: OptExpr) -> OptExpr {
    OptExpr::new(Operator::LogicalFilter(FilterOp { predicate }), vec![input])
}

fn join(
    join_type: JoinKind,
    condition: Option<ScalarId>,
    left: OptExpr,
    right: OptExpr,
) -> OptExpr {
    OptExpr::new(
        Operator::LogicalJoin(LogicalJoinOp {
            output_columns: None,
            naa_author: None,
            join_type,
            condition,
        }),
        vec![left, right],
    )
}

fn guarantees(arena: &mut ScalarArena, subtree: &OptExpr, predicate: ScalarId) -> bool {
    subtree_guarantees_predicate(
        arena,
        subtree,
        predicate,
        crate::optimizer::test_optimizer_control(),
    )
    .unwrap()
}

#[test]
fn equality_holds_in_either_order_and_through_other_filters() {
    let mut arena = ScalarArena::new();
    let below = columns_equal(&mut arena, 1, 2);
    let above = columns_equal(&mut arena, 3, 2);
    let plan = filter(above, scan(&[1, 2, 3, 4], vec![below]));
    for (left, right, expected) in [
        (1, 2, true),
        (2, 1, true),
        (1, 3, true),
        (3, 1, true),
        (1, 4, false),
    ] {
        let predicate = columns_equal(&mut arena, left, right);
        assert_eq!(guarantees(&mut arena, &plan, predicate), expected);
    }
}

#[test]
fn null_safe_equality_guarantees_only_itself() {
    let mut arena = ScalarArena::new();
    let [a, b, c] = [1, 2, 3].map(|id| column(&mut arena, id, DataType::Int64));
    let ab = compare(&mut arena, BinOp::EqForNull, a, b);
    let bc = compare(&mut arena, BinOp::EqForNull, b, c);
    let plan = scan(&[1, 2, 3], vec![ab, bc]);
    let swapped = compare(&mut arena, BinOp::EqForNull, b, a);
    assert!(guarantees(&mut arena, &plan, swapped));
    let ordinary = compare(&mut arena, BinOp::Eq, a, b);
    assert!(!guarantees(&mut arena, &plan, ordinary));
    let ac = compare(&mut arena, BinOp::EqForNull, a, c);
    assert!(!guarantees(&mut arena, &plan, ac));
}

#[test]
fn inclusive_range_and_its_two_bounds_are_the_same_guarantee() {
    let mut arena = ScalarArena::new();
    let probe = column(&mut arena, 1, DataType::Int64);
    let (low, high) = (int(&mut arena, 3), int(&mut arena, 9));
    let lower = compare(&mut arena, BinOp::Le, low, probe);
    let upper = compare(&mut arena, BinOp::Le, probe, high);
    let mut both =
        |op| arena.test_intern_operator(op, lower, upper, DecimalOverflowPolicy::OutputNull);
    let between = both(crate::common::BooleanOp::ExpandedConjunction);
    let bounds = both(crate::common::BooleanOp::And);
    for (existing, wanted) in [(between, bounds), (bounds, between)] {
        let plan = scan(&[1], vec![existing]);
        assert!(guarantees(&mut arena, &plan, wanted));
    }
    let half = scan(&[1], vec![lower]);
    assert!(!guarantees(&mut arena, &half, between));
}

#[test]
fn joins_pass_on_only_the_filters_of_their_preserved_inputs() {
    use JoinKind::*;
    for (join_type, left_holds, right_holds) in [
        (Inner, true, true),
        (Cross, true, true),
        (LeftOuter, true, false),
        (RightOuter, false, true),
        (FullOuter, false, false),
        (LeftSemi, true, false),
        (LeftAnti, true, false),
        (NullAwareLeftAnti, true, false),
        (
            LeftMark {
                nullable: true,
                mark: id(9),
            },
            true,
            false,
        ),
        (RightSemi, false, true),
        (RightAnti, false, true),
    ] {
        let mut arena = ScalarArena::new();
        let left = [columns_equal(&mut arena, 1, 2), column_is(&mut arena, 1, 7)];
        let right = [columns_equal(&mut arena, 3, 4), column_is(&mut arena, 3, 7)];
        let plan = join(
            join_type,
            None,
            scan(&[1, 2], left.to_vec()),
            scan(&[3, 4], right.to_vec()),
        );
        for predicate in left {
            assert_eq!(
                guarantees(&mut arena, &plan, predicate),
                left_holds,
                "{join_type:?}"
            );
        }
        for predicate in right {
            assert_eq!(
                guarantees(&mut arena, &plan, predicate),
                right_holds,
                "{join_type:?}"
            );
        }
    }
}

#[test]
fn only_an_inner_join_guarantees_its_own_condition() {
    for (join_type, expected) in [(JoinKind::Inner, true), (JoinKind::LeftOuter, false)] {
        let mut arena = ScalarArena::new();
        let condition = columns_equal(&mut arena, 1, 2);
        let plan = join(
            join_type,
            Some(condition),
            scan(&[1], vec![]),
            scan(&[2], vec![]),
        );
        assert_eq!(guarantees(&mut arena, &plan, condition), expected);
    }
}

#[test]
fn projection_renames_what_its_input_guarantees() {
    let mut arena = ScalarArena::new();
    let equal = columns_equal(&mut arena, 1, 2);
    let constant = column_is(&mut arena, 1, 7);
    let items = [(1, 11), (2, 12), (3, 13)]
        .into_iter()
        .map(|(source, target)| ScalarProjectItem {
            expr: column(&mut arena, source, DataType::Int64),
            output_name: format!("c{target}"),
            output_column_id: id(target),
            expr_display: None,
        })
        .collect();
    let plan = OptExpr::new(
        Operator::LogicalProject(ProjectOp {
            items,
            output_qualifier: None,
        }),
        vec![scan(&[1, 2, 3], vec![equal, constant])],
    );
    let renamed = columns_equal(&mut arena, 12, 11);
    assert!(guarantees(&mut arena, &plan, renamed));
    let renamed = column_is(&mut arena, 11, 7);
    assert!(guarantees(&mut arena, &plan, renamed));
    let unrelated = columns_equal(&mut arena, 11, 13);
    assert!(!guarantees(&mut arena, &plan, unrelated));
    assert!(
        !guarantees(&mut arena, &plan, constant),
        "the source column is not an output of the projection"
    );
}

#[test]
fn aggregate_passes_on_only_filters_of_its_grouping_columns() {
    let mut arena = ScalarArena::new();
    let predicates = [
        columns_equal(&mut arena, 1, 2),
        column_is(&mut arena, 1, 7),
        column_is(&mut arena, 3, 8),
    ];
    let keys = vec![output(1, DataType::Int64), output(2, DataType::Int64)];
    let group_by = [1, 2]
        .map(|key| column(&mut arena, key, DataType::Int64))
        .to_vec();
    let plan = OptExpr::new(
        Operator::LogicalAggregate(LogicalAggregateOp::single(
            group_by,
            vec![],
            AggregateOutputLayout::new(keys.clone(), vec![]),
            keys,
        )),
        vec![scan(&[1, 2, 3], predicates.to_vec())],
    );
    for (predicate, expected) in predicates.into_iter().zip([true, true, false]) {
        assert_eq!(guarantees(&mut arena, &plan, predicate), expected);
    }
}

#[test]
fn fallible_term_is_never_reported_as_guaranteed() {
    let mut arena = ScalarArena::new();
    let divisor = column(&mut arena, 1, DataType::Int64);
    let hundred = int(&mut arena, 100);
    let ten = int(&mut arena, 10);
    let quotient = compare(&mut arena, BinOp::Div, hundred, divisor);
    let risky = compare(&mut arena, BinOp::Gt, quotient, ten);
    let plan = scan(&[1], vec![risky]);
    assert!(!guarantees(&mut arena, &plan, risky));
}

fn selected_text(arena: &mut ScalarArena, values: Vec<&str>, ordinal: u32) -> ScalarId {
    use arrow::array::{Array, StringArray};
    let control = crate::optimizer::test_optimizer_control();
    let ty = FunctionValueType::new(DataType::Utf8, false);
    let value = novarocks_functions::ConstantPool::try_new(
        std::sync::Arc::new(ty.try_to_field("selected").unwrap()),
        ty.clone(),
        StringArray::from(values).to_data(),
        crate::constant::test_constant_policy(),
        CompilePhase::Validate,
        control,
    )
    .unwrap()
    .value(ordinal)
    .unwrap();
    arena
        .intern_observed(ScalarNode::Constant(value), ty, control)
        .unwrap()
}

#[test]
fn literals_match_by_selected_value_but_not_across_syntax_and_constants() {
    let mut arena = ScalarArena::new();
    let key = column(&mut arena, 1, DataType::Utf8);
    let same = selected_text(&mut arena, vec!["unused", "same"], 1);
    let copy = selected_text(&mut arena, vec!["same", "different"], 0);
    let different = selected_text(&mut arena, vec!["same", "different"], 1);
    let syntax = arena.intern(
        ScalarNode::Literal(HashableLiteral(LiteralValue::String("same".into()))),
        FunctionValueType::new(DataType::Utf8, false),
    );
    let existing = compare(&mut arena, BinOp::Eq, key, same);
    let plan = scan_of(DataType::Utf8, &[1], vec![existing]);
    for (literal, expected) in [(copy, true), (different, false), (syntax, false)] {
        let direct = compare(&mut arena, BinOp::Eq, key, literal);
        assert_eq!(guarantees(&mut arena, &plan, direct), expected);
        let swapped = compare(&mut arena, BinOp::Eq, literal, key);
        assert_eq!(guarantees(&mut arena, &plan, swapped), expected);
    }
}

#[test]
fn control_failure_while_renaming_a_term_is_returned_at_every_checkpoint() {
    struct Control {
        trace: std::sync::Mutex<Vec<(CompilePhase, u32)>>,
        refuse: Option<(usize, CompileControlError)>,
    }
    impl PureCompileControl for Control {
        fn checkpoint(&self, phase: CompilePhase, units: u32) -> Result<(), CompileControlError> {
            let mut trace = self.trace.lock().unwrap();
            trace.push((phase, units));
            match &self.refuse {
                Some((index, cause)) if *index == trace.len() - 1 => Err(cause.clone()),
                _ => Ok(()),
            }
        }
    }
    let mut arena = ScalarArena::new();
    let existing = column_is(&mut arena, 1, 7);
    let source = column(&mut arena, 1, DataType::Int64);
    let plan = OptExpr::new(
        Operator::LogicalProject(ProjectOp {
            items: vec![ScalarProjectItem {
                expr: source,
                output_name: "c11".into(),
                output_column_id: id(11),
                expr_display: None,
            }],
            output_qualifier: None,
        }),
        vec![scan(&[1], vec![existing])],
    );
    let wanted = column_is(&mut arena, 11, 7);
    let good = Control {
        trace: Default::default(),
        refuse: None,
    };
    assert!(subtree_guarantees_predicate(&mut arena, &plan, wanted, &good).unwrap());
    let trace = good.trace.into_inner().unwrap();
    assert!(!trace.is_empty());
    for index in 0..trace.len() {
        for cause in [
            CompileControlError::Cancelled,
            CompileControlError::DeadlineExceeded,
            CompileControlError::ResourceExhausted,
        ] {
            let control = Control {
                trace: Default::default(),
                refuse: Some((index, cause.clone())),
            };
            assert_eq!(
                subtree_guarantees_predicate(&mut arena, &plan, wanted, &control).unwrap_err(),
                SqlCompileError::from(cause)
            );
            assert_eq!(*control.trace.lock().unwrap(), trace[..=index]);
        }
    }
}
