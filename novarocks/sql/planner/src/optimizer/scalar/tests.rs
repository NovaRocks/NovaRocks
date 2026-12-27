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

//! Inspect interned scalar identities, checked types and binding provenance.

use super::*;
use crate::analysis::{BinOp, LiteralValue};
use crate::column_id::ColumnId;
use arrow::datatypes::DataType;

fn int() -> DataType {
    DataType::Int64
}

#[test]
fn intern_dedups_structurally_equal_nodes() {
    let mut a = ScalarArena::new();
    let c = a.intern(
        ScalarNode::ColumnRef(ColumnId(1)),
        FunctionValueType::new(int(), false),
    );
    let c2 = a.intern(
        ScalarNode::ColumnRef(ColumnId(1)),
        FunctionValueType::new(int(), false),
    );
    assert_eq!(c, c2, "same ColumnRef must intern to one id");
    let d = a.intern(
        ScalarNode::ColumnRef(ColumnId(2)),
        FunctionValueType::new(int(), false),
    );
    assert_ne!(c, d, "different ColumnRef must get different ids");

    let lit = a.intern(
        ScalarNode::Literal(HashableLiteral(LiteralValue::Int(7))),
        FunctionValueType::new(int(), false),
    );
    let add1 = a.test_intern_operator(
        BinOp::Add,
        c,
        lit,
        novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
    );
    let add2 = a.test_intern_operator(
        BinOp::Add,
        c,
        lit,
        novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
    );
    assert_eq!(
        add1, add2,
        "same BinaryOp over same child ids must intern to one id"
    );
    assert_eq!(a.data_type(add1), &int());
    assert!(!a.nullable(add1));
}

#[test]
fn sqlx1_function_scalar_arena_carries_catalog_volatility() {
    use novarocks_functions::{FunctionArgument, FunctionResultType};

    let mut arena = ScalarArena::new();
    let argument = arena.intern(
        ScalarNode::ColumnRef(ColumnId(1)),
        FunctionValueType::new(DataType::Utf8, false),
    );
    let catalog = sql_catalog![Numeric, Text];
    let control = crate::optimizer::test_optimizer_control();
    for (name, args, expected) in [
        ("rand", Vec::new(), FunctionVolatility::Volatile),
        ("lower", vec![argument], FunctionVolatility::Immutable),
    ] {
        let arguments = args
            .iter()
            .map(|&id| FunctionArgument::Value {
                value_type: arena.value_type(id).clone(),
                constant: None,
            })
            .collect::<Vec<_>>();
        let resolved = catalog
            .resolve_scalar_binding(name, &arguments, control)
            .unwrap();
        let FunctionResultType::Scalar(value_type) = &resolved.selected.result_type else {
            panic!("expected a scalar overload");
        };
        let value_type = value_type.clone();
        let volatility = resolved.semantics.volatility;
        let binding = crate::binding::SqlFunctionBinding::from_test(
            resolved,
            novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
        );
        let scalar = arena.intern(
            ScalarNode::FunctionCall {
                binding,
                volatility,
                name: name.into(),
                args,
                distinct: false,
            },
            value_type,
        );
        assert_eq!(arena.effects(scalar).expression.value_stability, expected);
    }
}

#[test]
fn commutative_ops_normalize_to_one_id() {
    let mut a = ScalarArena::new();
    let x = a.intern(
        ScalarNode::ColumnRef(ColumnId(1)),
        FunctionValueType::new(int(), false),
    );
    let y = a.intern(
        ScalarNode::ColumnRef(ColumnId(2)),
        FunctionValueType::new(int(), false),
    );
    let b = DataType::Boolean;
    let xy = a.intern(
        ScalarNode::BooleanConnective {
            op: crate::common::BooleanOp::And,
            left: x,
            right: y,
        },
        FunctionValueType::new(b.clone(), false),
    );
    let yx = a.intern(
        ScalarNode::BooleanConnective {
            op: crate::common::BooleanOp::And,
            left: y,
            right: x,
        },
        FunctionValueType::new(b.clone(), false),
    );
    assert_eq!(xy, yx, "AND must be commutative-normalized to one id");

    let sub_xy = a.test_intern_operator(
        BinOp::Sub,
        x,
        y,
        novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
    );
    let sub_yx = a.test_intern_operator(
        BinOp::Sub,
        y,
        x,
        novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
    );
    assert_ne!(sub_xy, sub_yx, "Sub must NOT be normalized");
}

mod bridge;
mod call_policy;
mod intrinsic_binding_helper;
mod overflow_policy;
