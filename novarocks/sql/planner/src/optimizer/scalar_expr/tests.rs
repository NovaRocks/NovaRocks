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

//! Inspect error, cast and boolean effects on private scalar nodes.

use arrow::datatypes::DataType;

use crate::analysis::BinOp;
use crate::column_id::ColumnId;
use crate::optimizer::scalar::{ScalarArena, ScalarId, ScalarNode};

use super::*;

fn col(arena: &mut ScalarArena, id: u32, nullable: bool) -> ScalarId {
    arena.intern(
        ScalarNode::ColumnRef(ColumnId(id)),
        novarocks_scalar_types::FunctionValueType::new(DataType::Int64, nullable),
    )
}

#[test]
fn signed_literal_widening_observation_keeps_sources_and_refuses_other_domains() {
    use novarocks_scalar_types::FunctionValueType as V;
    let mut arena = ScalarArena::new();
    let source = arena.intern(
        ScalarNode::Literal(HashableLiteral(LiteralValue::Int(127))),
        V::new(DataType::Int32, false),
    );
    let cast = arena.intern(
        ScalarNode::Cast {
            cast_mode: None,
            child: source,
            target: DataType::Int64,
            decimal_overflow_policy: novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
        },
        V::new(DataType::Int64, false),
    );
    assert_eq!(signed_integer_literal(&arena, cast), Some(127));
    let nullable_cast = arena.intern(
        ScalarNode::Cast {
            cast_mode: None,
            child: source,
            target: DataType::Int64,
            decimal_overflow_policy: novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
        },
        V::new(DataType::Int64, true),
    );
    assert!(
        !lossless_signed_widening(arena.value_type(source), arena.value_type(nullable_cast)),
        "column contract remains strict"
    );
    assert_eq!(
        signed_integer_literal(&arena, nullable_cast),
        Some(127),
        "the result's NULL promise does not turn a known non-null source into NULL"
    );
    assert!(matches!(arena.node(cast), ScalarNode::Cast { child, .. } if *child == source));
    assert_eq!(arena.value_type(source), &V::new(DataType::Int32, false));
    for (input, output, nullable) in [
        (DataType::Int64, DataType::Int32, false),
        (DataType::Int32, DataType::Float64, false),
        (DataType::Date32, DataType::Int64, false),
        (DataType::Int32, DataType::Int64, true),
    ] {
        let child = arena.intern(
            ScalarNode::Literal(HashableLiteral(LiteralValue::Int(1))),
            V::new(input, nullable),
        );
        let cast = arena.intern(
            ScalarNode::Cast {
                cast_mode: None,
                child,
                target: output.clone(),
                decimal_overflow_policy: novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
            },
            V::new(output, nullable),
        );
        assert_eq!(signed_integer_literal(&arena, cast), None);
    }
    let null = arena.intern(
        ScalarNode::Literal(HashableLiteral(LiteralValue::Null)),
        V::new(DataType::Int32, true),
    );
    assert_eq!(signed_integer_literal(&arena, null), None);
}

#[test]
fn strict_column_collection_rejects_unset_column_ref() {
    let mut arena = ScalarArena::new();
    let expr = arena.intern(
        ScalarNode::ColumnRef(ColumnId::UNSET),
        novarocks_scalar_types::FunctionValueType::new(DataType::Int64, true),
    );

    assert_eq!(collect_column_ids_strict(&arena, expr), None);
}

#[test]
fn split_and_combine_conjuncts_round_trip_column_refs() {
    let mut arena = ScalarArena::new();
    let a = col(&mut arena, 1, true);
    let b = col(&mut arena, 2, false);
    let and = arena.intern(
        ScalarNode::BooleanConnective {
            op: crate::common::BooleanOp::And,
            left: a,
            right: b,
        },
        novarocks_scalar_types::FunctionValueType::new(DataType::Boolean, false),
    );

    let mut parts = Vec::new();
    split_conjuncts(&arena, and, &mut parts);
    assert_eq!(parts, vec![a, b]);

    let rebuilt = combine_conjuncts(
        &mut arena,
        parts,
        crate::optimizer::test_optimizer_control(),
    )
    .unwrap()
    .unwrap();
    assert!(matches!(
        arena.node(rebuilt),
        ScalarNode::BooleanConnective {
            op: crate::common::BooleanOp::And,
            ..
        }
    ));
    assert_eq!(arena.data_type(rebuilt), &DataType::Boolean);
    assert!(arena.nullable(rebuilt));
}
#[test]
fn checked_error_effect_is_independent_from_function_volatility() {
    use novarocks_scalar_types::DecimalOverflowPolicy::{OutputNull, ReportError};
    let mut arena = ScalarArena::new();
    let child = arena.intern(
        ScalarNode::ColumnRef(ColumnId(1)),
        novarocks_scalar_types::FunctionValueType::new(DataType::Decimal128(38, 0), true),
    );
    let integer = arena.intern(
        ScalarNode::ColumnRef(ColumnId(2)),
        novarocks_scalar_types::FunctionValueType::new(DataType::Int64, true),
    );
    let nullable = arena.intern(
        ScalarNode::Cast {
            cast_mode: Some(novarocks_scalar_types::TrinoCastMode::Try),
            child: integer,
            target: DataType::Decimal128(9, 0),
            decimal_overflow_policy: OutputNull,
        },
        novarocks_scalar_types::FunctionValueType::new(DataType::Decimal128(9, 0), true),
    );
    let throwing = arena.intern(
        ScalarNode::Cast {
            cast_mode: Some(novarocks_scalar_types::TrinoCastMode::Explicit),
            child,
            target: DataType::Decimal128(9, 0),
            decimal_overflow_policy: ReportError,
        },
        novarocks_scalar_types::FunctionValueType::new(DataType::Decimal128(9, 0), true),
    );
    assert!(!arena.effects(nullable).may_raise_data());
    assert!(arena.effects(throwing).may_raise_data());
    assert!(
        !arena
            .effects(throwing)
            .expression
            .value_stability
            .is_volatile()
    );
    let predicate = arena.test_intern_operator(BinOp::Eq, throwing, nullable, OutputNull);
    assert!(arena.effects(predicate).may_raise_data());
    assert!(
        !arena
            .effects(predicate)
            .expression
            .value_stability
            .is_volatile()
    );
}

mod intrinsic_cast_effect;
mod intrinsic_error_consumer;
mod selected_boolean_consumer;
