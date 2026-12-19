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
use arrow::array::{Array, BooleanArray};
use arrow::datatypes::DataType;
use novarocks_functions::ConstantPool;
use novarocks_scalar_types::{CompilePhase, FunctionValueType};
use std::sync::Arc;

#[test]
fn factor_common_join_equality_removes_actual_selected_true_constant_residuals() {
    let control = crate::optimizer::test_optimizer_control();
    let mut arena = ScalarArena::new();
    let source_type = FunctionValueType::new(DataType::Boolean, false);
    let pool = ConstantPool::try_new(
        Arc::new(source_type.try_to_field("source.bool").unwrap()),
        source_type.clone(),
        BooleanArray::from(vec![false, true]).to_data(),
        crate::constant::test_constant_policy(),
        CompilePhase::Validate,
        control,
    )
    .unwrap();
    let selected_true = arena
        .intern_observed(
            ScalarNode::Constant(pool.value(1).unwrap()),
            source_type.clone(),
            control,
        )
        .unwrap();
    let left_column = ColumnId::new_for_test(701);
    let right_column = ColumnId::new_for_test(702);
    let left = arena
        .intern_observed(
            ScalarNode::ColumnRef(left_column),
            FunctionValueType::new(DataType::Int64, false),
            control,
        )
        .unwrap();
    let right = arena
        .intern_observed(
            ScalarNode::ColumnRef(right_column),
            FunctionValueType::new(DataType::Int64, false),
            control,
        )
        .unwrap();
    let mut binary = |op: crate::common::binary_operator::TestOperator, left, right| {
        arena.test_intern_operator(
            op,
            left,
            right,
            novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
        )
    };
    let equality = binary(BinOp::Eq.into(), left, right);
    let first = binary(
        crate::common::BooleanOp::And.into(),
        equality,
        selected_true,
    );
    let second = binary(
        crate::common::BooleanOp::And.into(),
        selected_true,
        equality,
    );
    let disjunction = binary(crate::common::BooleanOp::Or.into(), first, second);
    let node_count = arena.node_count();
    let (common, residual) = factor_common_eq_from_or(
        &mut arena,
        disjunction,
        &HashSet::from([left_column]),
        &HashSet::from([right_column]),
        control,
    )
    .unwrap();
    assert_eq!(common, vec![equality]);
    assert_eq!(residual, None);
    assert_eq!(arena.node_count(), node_count);
    let ScalarNode::Constant(actual) = arena.node(selected_true) else {
        panic!("expected original constant");
    };
    assert_eq!(actual.ordinal(), 1);
    assert_eq!(actual.try_boolean().unwrap(), Some(true));
}
