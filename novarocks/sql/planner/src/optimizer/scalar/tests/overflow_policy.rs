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

use super::super::*;
use crate::analysis::ExprKind;
use crate::planner::optimizer_bridge::scalar::{intern_typed, materialize};
use novarocks_scalar_types::DecimalOverflowPolicy::{OutputNull, ReportError};

#[test]
fn arithmetic_and_cast_interning_do_not_merge_different_error_policies() {
    let mut arena = ScalarArena::new();
    let child = arena.intern(
        ScalarNode::ColumnRef(ColumnId(1)),
        FunctionValueType::new(DataType::Decimal128(38, 0), true),
    );
    let mut ids = Vec::new();
    for policy in [OutputNull, ReportError] {
        ids.push(arena.test_intern_operator(crate::common::BinOp::Add, child, child, policy));
        ids.push(arena.intern(
            ScalarNode::Cast {
                cast_mode: None,
                child,
                target: DataType::Decimal128(9, 0),
                decimal_overflow_policy: policy,
            },
            FunctionValueType::new(DataType::Decimal128(9, 0), true),
        ));
    }
    assert_ne!(ids[0], ids[2]);
    assert_ne!(ids[1], ids[3]);
    for id in ids {
        let typed = materialize(&arena, id, crate::optimizer::test_optimizer_control()).unwrap();
        assert_eq!(
            intern_typed(
                &mut arena,
                &typed,
                crate::optimizer::test_optimizer_control()
            )
            .unwrap(),
            id
        );
        let expected = match arena.node(id) {
            ScalarNode::FunctionCall { binding, .. } => binding.decimal_overflow_policy(),
            ScalarNode::Cast {
                decimal_overflow_policy,
                ..
            } => *decimal_overflow_policy,
            _ => panic!("arithmetic or cast"),
        };
        let actual = match typed.kind {
            ExprKind::FunctionCall { binding, .. } => binding.decimal_overflow_policy(),
            ExprKind::Cast {
                decimal_overflow_policy,
                ..
            } => decimal_overflow_policy,
            _ => panic!("typed arithmetic or cast"),
        };
        assert_eq!(actual, expected);
    }
}
