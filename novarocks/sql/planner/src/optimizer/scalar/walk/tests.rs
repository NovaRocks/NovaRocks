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

use arrow::datatypes::DataType;
use novarocks_scalar_types::{DecimalOverflowPolicy, FunctionValueType};

use super::*;
use crate::analysis::{AggregateOccurrence, LiteralValue, LocalBindingId};
use crate::functions::FunctionVolatility;
use crate::optimizer::scalar::{HashableLiteral, SortKey};

fn intern(arena: &mut ScalarArena, node: ScalarNode) -> ScalarId {
    arena
        .intern_observed(
            node,
            FunctionValueType::new(DataType::Int64, false),
            crate::optimizer::test_optimizer_control(),
        )
        .unwrap()
}

fn leaves<const N: usize>(arena: &mut ScalarArena) -> [ScalarId; N] {
    std::array::from_fn(|value| {
        let literal = HashableLiteral(LiteralValue::Int(value as i64));
        intern(arena, ScalarNode::Literal(literal))
    })
}

fn sort(expr: ScalarId) -> SortKey {
    SortKey {
        expr,
        asc: true,
        nulls_first: false,
        display: None,
    }
}

#[test]
fn every_child_position_is_visited_once_in_source_order() {
    let mut arena = ScalarArena::new();
    let ids = leaves::<6>(&mut arena);
    let [a, b, c, d, e, f] = ids;
    let binding = crate::optimizer::scalar::test_function_binding(
        &arena,
        "walk",
        &[a],
        DataType::Int64,
        false,
        FunctionVolatility::Immutable,
    );
    let parents = [
        (
            ScalarNode::BooleanConnective {
                left: a,
                op: crate::common::BooleanOp::And,
                right: b,
            },
            2,
        ),
        (
            ScalarNode::Let {
                binding: LocalBindingId(1),
                initializer: a,
                body: b,
            },
            2,
        ),
        (
            ScalarNode::Cast {
                cast_mode: None,
                child: a,
                target: DataType::Int64,
                decimal_overflow_policy: DecimalOverflowPolicy::ReportError,
            },
            1,
        ),
        (
            ScalarNode::IsNull {
                child: a,
                negated: false,
            },
            1,
        ),
        (ScalarNode::Nested(a), 1),
        (
            ScalarNode::FunctionCall {
                name: "walk".into(),
                args: vec![a, b, c],
                distinct: false,
                binding: binding.clone(),
                volatility: FunctionVolatility::Immutable,
            },
            3,
        ),
        (
            ScalarNode::AggregateCall {
                occurrence: Some(AggregateOccurrence::new()),
                filter: Some(a),
                name: "walk".into(),
                args: vec![b, c],
                distinct: false,
                order_by: vec![sort(d), sort(e)],
                resolved: binding.clone(),
            },
            5,
        ),
        (
            ScalarNode::Case {
                ieee_float_equality: false,
                operand: Some(a),
                when_then: vec![(b, c), (d, e)],
                else_expr: Some(f),
            },
            6,
        ),
        (
            ScalarNode::WindowCall {
                name: "walk".into(),
                args: vec![a],
                distinct: false,
                binding,
                partition_by: vec![b],
                function_order_by: vec![sort(c)],
                aggregate_binding: None,
                order_by: vec![sort(d)],
                window_frame: None,
                ignore_nulls: false,
            },
            4,
        ),
        (
            ScalarNode::LambdaFunction {
                params: vec![],
                body: a,
            },
            1,
        ),
        (
            ScalarNode::Lambda {
                params: vec!["x".into()],
                body: a,
            },
            1,
        ),
    ];
    for (node, children) in parents {
        let mut seen = Vec::new();
        try_for_each_child::<Infallible>(&node, &mut |child| {
            seen.push(child);
            Ok(true)
        })
        .unwrap();
        assert_eq!(seen, ids[..children], "{node:?}");
    }
}

#[test]
fn a_deep_walk_honors_skip_and_stop() {
    const DEPTH: usize = 20_000;
    let mut arena = ScalarArena::new();
    let [left, right] = leaves(&mut arena);
    let deep = (0..DEPTH).fold(left, |child, _| {
        intern(&mut arena, ScalarNode::Nested(child))
    });
    let root = intern(
        &mut arena,
        ScalarNode::BooleanConnective {
            left: deep,
            op: crate::common::BooleanOp::Or,
            right,
        },
    );

    let mut visited = 0;
    assert!(walk_scalar(&arena, root, &mut |_, _| {
        visited += 1;
        Visit::Continue
    }));
    assert_eq!(visited, DEPTH + 3);

    let mut seen = Vec::new();
    assert!(walk_scalar(&arena, root, &mut |id, _| {
        seen.push(id);
        if id == deep {
            Visit::SkipChildren
        } else {
            Visit::Continue
        }
    }));
    assert_eq!(seen, [root, deep, right]);

    seen.clear();
    assert!(!walk_scalar(&arena, root, &mut |id, _| {
        seen.push(id);
        if id == deep {
            Visit::Stop
        } else {
            Visit::Continue
        }
    }));
    assert_eq!(seen, [root, deep]);
    assert!(any_scalar(&arena, root, &|id, _| id == left));
}
