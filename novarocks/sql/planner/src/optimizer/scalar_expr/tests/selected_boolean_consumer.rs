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
use arrow::array::{ArrayRef, BooleanArray, Int64Array, LargeBinaryArray};
use novarocks_functions::{ConstantPool, ConstantValue};
use novarocks_scalar_types::{
    CompileControlError, CompilePhase, FunctionValueType, PureCompileControl, ValueLogicalType,
};
use std::sync::{Arc, Mutex};

#[derive(Default)]
struct Control {
    trace: Mutex<Vec<u32>>,
    refuse: Option<(usize, CompileControlError)>,
}
impl PureCompileControl for Control {
    fn checkpoint(&self, phase: CompilePhase, units: u32) -> Result<(), CompileControlError> {
        assert_eq!(phase, CompilePhase::Validate);
        assert!(units <= 256);
        let mut trace = self.trace.lock().unwrap();
        trace.push(units);
        match self.refuse.clone() {
            Some((at, error)) if trace.len() == at + 1 => Err(error),
            _ => Ok(()),
        }
    }
}
fn constant(array: ArrayRef, logical: ValueLogicalType, ordinal: u32) -> ConstantValue {
    let ty =
        FunctionValueType::try_with_logical_type(array.data_type().clone(), true, logical).unwrap();
    let field = Arc::new(
        ty.try_to_field("actual.constant").unwrap().with_metadata(
            ty.try_to_field("actual.constant")
                .unwrap()
                .metadata()
                .iter()
                .map(|(key, value)| (key.clone(), value.clone()))
                .chain([("provider.fact".to_owned(), "kept".to_owned())])
                .collect::<std::collections::HashMap<String, String>>(),
        ),
    );
    ConstantPool::try_new(
        field,
        ty,
        array.to_data(),
        crate::constant::test_constant_policy(),
        CompilePhase::Validate,
        &Control::default(),
    )
    .unwrap()
    .value(ordinal)
    .unwrap()
}
fn intern(arena: &mut ScalarArena, value: ConstantValue) -> ScalarId {
    let ty = value.value_type().clone();
    arena
        .intern_observed(ScalarNode::Constant(value), ty, &Control::default())
        .unwrap()
}

#[test]
fn selected_count_uses_logical_null_and_not_boolean_or_json_payload_truth() {
    let mut arena = ScalarArena::new();
    let source: ArrayRef = Arc::new(Int64Array::from(vec![Some(7), None]));
    for (value, expected) in [
        (constant(source.clone(), ValueLogicalType::Physical, 1), 0),
        (constant(source, ValueLogicalType::Physical, 0), 1),
        (
            constant(
                Arc::new(BooleanArray::from(vec![false])),
                ValueLogicalType::Physical,
                0,
            ),
            1,
        ),
        (
            constant(
                Arc::new(LargeBinaryArray::from(vec![b"\x02\x20".as_slice()])),
                ValueLogicalType::Json,
                0,
            ),
            1,
        ),
    ] {
        let ty = value.value_type().clone();
        let ordinal = value.ordinal();
        let id = intern(&mut arena, value);
        assert_eq!(
            literal_count_value(&arena, id, &Control::default()).unwrap(),
            Some(expected)
        );
        assert_eq!(arena.value_type(id), &ty);
        let ScalarNode::Constant(actual) = arena.node(id) else {
            panic!("expected selected constant")
        };
        assert_eq!(actual.ordinal(), ordinal);
        assert_eq!(actual.field().metadata()["provider.fact"], "kept");
    }
    let column = arena.intern(
        ScalarNode::ColumnRef(crate::column_id::ColumnId::new_for_test(91)),
        FunctionValueType::new(DataType::Int64, true),
    );
    assert_eq!(
        literal_count_value(&arena, column, &Control::default()).unwrap(),
        None
    );
}

#[test]
fn selected_count_original_control_refusal_preserves_prefix_and_arena() {
    let mut arena = ScalarArena::new();
    let id = intern(
        &mut arena,
        constant(
            Arc::new(Int64Array::from(vec![Some(7), None])),
            ValueLogicalType::Physical,
            1,
        ),
    );
    let baseline = Control::default();
    assert_eq!(literal_count_value(&arena, id, &baseline).unwrap(), Some(0));
    let trace = baseline.trace.into_inner().unwrap();
    let nodes = arena.node_count();
    for at in 0..trace.len() {
        for (cause, expected) in [
            (
                CompileControlError::Cancelled,
                crate::compiler::SqlCompileError::Cancelled,
            ),
            (
                CompileControlError::DeadlineExceeded,
                crate::compiler::SqlCompileError::DeadlineExceeded,
            ),
            (
                CompileControlError::ResourceExhausted,
                crate::compiler::SqlCompileError::ResourceExhausted,
            ),
        ] {
            let control = Control {
                refuse: Some((at, cause)),
                ..Control::default()
            };
            assert_eq!(
                literal_count_value(&arena, id, &control).unwrap_err(),
                expected
            );
            assert_eq!(*control.trace.lock().unwrap(), trace[..=at]);
            assert_eq!(arena.node_count(), nodes);
        }
    }
}

#[test]
fn selected_boolean_true_false_and_typed_null_keep_actual_ordinal_and_source_type() {
    let source: ArrayRef = Arc::new(BooleanArray::from(vec![Some(false), Some(true), None]));
    let mut arena = ScalarArena::new();
    for (ordinal, expected) in [(0, Some(false)), (1, Some(true)), (2, None)] {
        let value = constant(source.clone(), ValueLogicalType::Physical, ordinal);
        let expected_type = value.value_type().clone();
        let id = intern(&mut arena, value);
        assert_eq!(arena.value_type(id), &expected_type);
        assert_eq!(
            boolean_literal_value(&arena, id, &Control::default()).unwrap(),
            expected
        );
        assert_eq!(
            is_true_literal(&arena, id, &Control::default()).unwrap(),
            expected == Some(true)
        );
        let ScalarNode::Constant(actual) = arena.node(id) else {
            panic!("expected checked constant")
        };
        assert_eq!(actual.ordinal(), ordinal);
        assert_eq!(actual.field().metadata()["provider.fact"], "kept");
    }
}

#[test]
fn selected_boolean_wrong_types_are_no_match_and_false_source_metadata_is_rejected() {
    let mut arena = ScalarArena::new();
    for value in [
        constant(
            Arc::new(Int64Array::from(vec![1])),
            ValueLogicalType::Physical,
            0,
        ),
        constant(
            Arc::new(LargeBinaryArray::from(vec![b"\x02\x42\x01".as_slice()])),
            ValueLogicalType::Json,
            0,
        ),
    ] {
        let id = intern(&mut arena, value);
        assert_eq!(
            boolean_literal_value(&arena, id, &Control::default()).unwrap(),
            None
        );
        assert!(!is_true_literal(&arena, id, &Control::default()).unwrap());
    }
    let value = constant(
        Arc::new(BooleanArray::from(vec![true])),
        ValueLogicalType::Physical,
        0,
    );
    let error = arena
        .intern_observed(
            ScalarNode::Constant(value),
            FunctionValueType::new(DataType::Boolean, false),
            &Control::default(),
        )
        .unwrap_err();
    assert!(matches!(
        error,
        crate::compiler::SqlCompileError::Compilation(_)
    ));
}

#[test]
fn selected_boolean_each_original_callback_refusal_has_no_replay_or_publication() {
    let mut arena = ScalarArena::new();
    let id = intern(
        &mut arena,
        constant(
            Arc::new(BooleanArray::from(vec![false, true])),
            ValueLogicalType::Physical,
            1,
        ),
    );
    let baseline = Control::default();
    assert!(is_true_literal(&arena, id, &baseline).unwrap());
    let trace = baseline.trace.into_inner().unwrap();
    assert_eq!(trace[0], 0);
    assert!(trace.last().copied().unwrap() > 0);
    let nodes = arena.node_count();
    for at in 0..trace.len() {
        for (cause, expected) in [
            (
                CompileControlError::Cancelled,
                crate::compiler::SqlCompileError::Cancelled,
            ),
            (
                CompileControlError::DeadlineExceeded,
                crate::compiler::SqlCompileError::DeadlineExceeded,
            ),
            (
                CompileControlError::ResourceExhausted,
                crate::compiler::SqlCompileError::ResourceExhausted,
            ),
        ] {
            let control = Control {
                refuse: Some((at, cause)),
                ..Control::default()
            };
            assert_eq!(is_true_literal(&arena, id, &control).unwrap_err(), expected);
            assert_eq!(*control.trace.lock().unwrap(), trace[..=at]);
            assert_eq!(arena.node_count(), nodes);
        }
    }
}
