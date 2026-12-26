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

use std::sync::atomic::{AtomicU32, Ordering::Relaxed};

use arrow::datatypes::DataType;
use novarocks_scalar_types::{
    CompileControlError, CompilePhase, DecimalOverflowPolicy, FunctionValueType, PureCompileControl,
};
use novarocks_sql_parser::ast::AstBox;

use super::*;
use crate::analysis::{
    AggregateOccurrence, LiteralValue, LocalBindingId, SortItem, test_function_binding,
};
use crate::functions::FunctionVolatility;

fn typed(kind: ExprKind) -> TypedExpr {
    TypedExpr {
        kind,
        value_type: FunctionValueType::new(DataType::Int64, false),
    }
}

fn leaf(value: i64) -> TypedExpr {
    typed(ExprKind::Literal(LiteralValue::Int(value)))
}

fn boxed(value: i64) -> AstBox<TypedExpr> {
    AstBox::new(leaf(value))
}

fn sort(value: i64) -> SortItem {
    SortItem {
        expr: leaf(value),
        asc: true,
        nulls_first: false,
    }
}

fn binding() -> crate::binding::SqlFunctionBinding {
    test_function_binding(
        "walk",
        &[leaf(0)],
        DataType::Int64,
        false,
        FunctionVolatility::Immutable,
    )
}

/// One expression per kind that owns children, with leaves numbered in the
/// order the traversal must report them.
fn parents() -> Vec<(TypedExpr, i64)> {
    let connective = ExprKind::BooleanConnective {
        left: boxed(0),
        op: crate::common::BooleanOp::And,
        right: boxed(1),
    };
    let binding_scope = ExprKind::Let {
        binding: LocalBindingId(1),
        initializer: boxed(0),
        body: boxed(1),
    };
    let cast = ExprKind::Cast {
        cast_mode: None,
        expr: boxed(0),
        target: DataType::Int64,
        decimal_overflow_policy: DecimalOverflowPolicy::ReportError,
    };
    let is_null = ExprKind::IsNull {
        expr: boxed(0),
        negated: false,
    };
    let call = ExprKind::FunctionCall {
        name: "walk".into(),
        args: vec![leaf(0), leaf(1), leaf(2)].into(),
        distinct: false,
        binding: binding(),
        volatility: FunctionVolatility::Immutable,
    };
    let aggregate = ExprKind::AggregateCall {
        occurrence: AggregateOccurrence::new(),
        filter: Some(boxed(0)),
        name: "walk".into(),
        args: vec![leaf(1), leaf(2)].into(),
        distinct: false,
        order_by: vec![sort(3), sort(4)].into(),
        resolved: binding(),
    };
    let case = ExprKind::Case {
        ieee_float_equality: false,
        operand: Some(boxed(0)),
        when_then: vec![(leaf(1), leaf(2)), (leaf(3), leaf(4))].into(),
        else_expr: Some(boxed(5)),
    };
    let window = ExprKind::WindowCall {
        key_sources: Default::default(),
        name: "walk".into(),
        args: vec![leaf(0)].into(),
        distinct: false,
        binding: binding(),
        partition_by: vec![leaf(1)].into(),
        function_order_by: vec![sort(2)].into(),
        aggregate_binding: None,
        order_by: vec![sort(3)].into(),
        window_frame: None,
        ignore_nulls: false,
    };
    let lambda_function = ExprKind::LambdaFunction {
        params: vec![],
        body: boxed(0),
    };
    let lambda = ExprKind::Lambda {
        params: vec!["x".into()],
        body: boxed(0),
    };
    [
        (connective, 2),
        (binding_scope, 2),
        (cast, 1),
        (is_null, 1),
        (ExprKind::Nested(boxed(0)), 1),
        (call, 3),
        (aggregate, 5),
        (case, 6),
        (window, 4),
        (lambda_function, 1),
        (lambda, 1),
    ]
    .map(|(kind, children)| (typed(kind), children))
    .into()
}

fn literal(expr: &TypedExpr) -> Option<i64> {
    match expr.kind {
        ExprKind::Literal(LiteralValue::Int(value)) => Some(value),
        _ => None,
    }
}

#[test]
fn every_child_position_is_visited_once_in_source_order() {
    for (parent, children) in parents() {
        let mut seen = Vec::new();
        assert!(walk_expression(&parent, &mut |expr| {
            seen.push(literal(expr));
            Visit::Continue
        }));
        let expected: Vec<_> = std::iter::once(None)
            .chain((0..children).map(Some))
            .collect();
        assert_eq!(seen, expected, "{:?}", parent.kind);
    }
}

#[test]
fn skipping_children_keeps_siblings_and_stopping_ends_the_walk() {
    let tree = typed(ExprKind::BooleanConnective {
        left: AstBox::new(typed(ExprKind::Nested(boxed(7)))),
        op: crate::common::BooleanOp::Or,
        right: boxed(8),
    });
    let mut seen = Vec::new();
    assert!(walk_expression(&tree, &mut |expr| {
        seen.extend(literal(expr));
        match expr.kind {
            ExprKind::Nested(_) => Visit::SkipChildren,
            _ => Visit::Continue,
        }
    }));
    assert_eq!(seen, [8]);

    seen.clear();
    assert!(!walk_expression(&tree, &mut |expr| {
        seen.extend(literal(expr));
        match literal(expr) {
            Some(7) => Visit::Stop,
            _ => Visit::Continue,
        }
    }));
    assert_eq!(seen, [7]);
}

struct CancelAfter(AtomicU32);

impl PureCompileControl for CancelAfter {
    fn checkpoint(&self, _: CompilePhase, _: u32) -> Result<(), CompileControlError> {
        self.0
            .try_update(Relaxed, Relaxed, |left| left.checked_sub(1))
            .map(|_| ())
            .map_err(|_| CompileControlError::Cancelled)
    }
}

#[test]
fn cancellation_ends_a_deep_walk_before_the_next_expression() {
    const DEPTH: usize = 20_000;
    let deep = (0..DEPTH).fold(leaf(0), |expr, _| {
        typed(ExprKind::Nested(AstBox::new(expr)))
    });
    let mut complete = 0;
    assert!(walk_expression(&deep, &mut |_| {
        complete += 1;
        Visit::Continue
    }));
    assert_eq!(complete, DEPTH + 1);

    // The first checkpoint belongs to scope entry, the second to one full
    // work quantum. The refused third one must end the traversal.
    let control = CancelAfter(AtomicU32::new(2));
    let mut work = CompileCheckpoints::try_new(&control, CompilePhase::LowerProgram).unwrap();
    let mut visited = 0;
    let result = walk_expression_observed(&deep, &mut work, &mut |_| {
        visited += 1;
        Ok(Visit::Continue)
    });
    assert!(matches!(result, Err(SqlCompileError::Cancelled)));
    assert!(visited < 1_024, "visited {visited} after cancellation");
}
