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

use super::*;
use arrow_array::StructArray;
use arrow_buffer::NullBuffer;
use arrow_schema::Field;
use novarocks_functions::{
    ConstantValue, FunctionArgument, FunctionBindingError, FunctionId, FunctionResultType,
    authoring::{ArgumentControl, FunctionNullBehavior},
    testkit::{CallBinding, CallCase, PreparedCallPair},
};

fn trusted(
    name: &str,
    arguments: &[FunctionArgument],
    expected: Option<&FunctionValueType>,
) -> Result<PreparedCallPair, FunctionBindingError> {
    let function = FunctionId::try_new(format!("builtin.scalar/{name}/v1")).unwrap();
    let control = CompileRecorder::new(None);
    let mut call = CallCase::scalar(
        name,
        catalogue(),
        CallBinding::Trusted(&function),
        arguments,
    );
    call.request.expected_result_type = expected;
    let bound = call.bind(&control)?;
    let exact = CallBinding::Exact {
        function: &function,
        overload: &bound.selected.overload,
    }
    .bind(catalogue().metadata(), bound.kind, call.request, &control)?;
    assert_eq!(exact.selected, bound.selected);
    let fresh = call.prepare_fresh(&bound, &control).unwrap();
    let frozen = call
        .prepare_frozen(&bound, fresh.call_contract().effects(), &control)
        .unwrap();
    assert!(control.snapshot().violation.is_none());
    let pair = PreparedCallPair::try_new(bound, fresh, frozen).unwrap();
    assert_eq!(
        pair.call_effects().null_behavior,
        FunctionNullBehavior::CalledOnNull
    );
    assert_eq!(
        pair.call_effects().argument_control,
        ArgumentControl::OrderedNull
    );
    Ok(pair)
}

fn field(name: &str, nullable: bool) -> Field {
    Field::new(name, DataType::Int32, nullable)
}

fn row(fields: Vec<Field>, nullable: bool) -> FunctionValueType {
    FunctionValueType::new(DataType::Struct(fields.into()), nullable)
}

#[test]
fn row_constructor_requires_the_exact_non_null_root_and_all_child_declarations() {
    let source = [
        argument(FunctionValueType::new(DataType::Int32, false)),
        argument(FunctionValueType::new(DataType::Int32, true)),
    ];
    let valid = row(vec![field("ID", false), field("", true)], false);
    assert!(trusted("row", &source, None).is_err());
    for invalid in [
        valid.with_nullable(true).unwrap(),
        row(vec![field("ID", false)], false),
        row(vec![field("ID", false), field("", false)], false),
        row(
            vec![Field::new("ID", DataType::Int64, false), field("", true)],
            false,
        ),
    ] {
        assert!(trusted("row", &source, Some(&invalid)).is_err());
    }
    let pair = trusted("row", &source, Some(&valid)).unwrap();
    let id: ArrayRef = Arc::new(Int32Array::from(vec![7]));
    let column: ArrayRef = Arc::new(Int32Array::from(vec![Some(10), None, Some(30), Some(40)]));
    let args = [
        EvaluatedArgument::Scalar(&id),
        EvaluatedArgument::Column(&column),
    ];
    let selection = Selection::try_sparse(4, &[1, 3]).unwrap();
    for kernel in kernels(&pair) {
        assert!(!kernel.permits_selected_row_reuse());
        assert!(!kernel.supports_scalar_broadcast(0));
        assert_eq!(kernel.contract().result_type(), &valid);
        let output = instance(kernel)
            .evaluate_checked(selection, &args, &EvaluationRecorder::new(false, None))
            .unwrap();
        assert!(output.errors().is_empty());
        let row = output
            .values()
            .as_any()
            .downcast_ref::<StructArray>()
            .unwrap();
        assert_eq!(row.null_count(), 0);
        assert_eq!(row.data_type(), valid.data_type());
        assert_eq!(
            row.column(0).to_data(),
            Int32Array::from(vec![7, 7]).to_data()
        );
        assert_eq!(
            row.column(1).to_data(),
            Int32Array::from(vec![None, Some(40)]).to_data()
        );
    }
}

fn ordinal(i: i32) -> FunctionArgument {
    let value_type = FunctionValueType::new(DataType::Int32, false);
    let constant = ConstantValue::from_i32(
        Arc::new(field("ordinal", false)),
        value_type.clone(),
        i,
        ConstantValidation::INPUT_DERIVED,
        CompilePhase::Validate,
        &CompileRecorder::new(None),
    )
    .unwrap();
    FunctionArgument::Value {
        value_type,
        constant: Some(constant),
    }
}

#[test]
fn identical_field_types_use_frozen_ordinals_and_parent_nulls_mask_hidden_children() {
    let fields = vec![field("a", false), field("b", false)];
    let source: ArrayRef = Arc::new(StructArray::new(
        fields.clone().into(),
        vec![
            Arc::new(Int32Array::from(vec![17, 101, 19])),
            Arc::new(Int32Array::from(vec![23, 102, 29])),
        ],
        Some(NullBuffer::from(vec![true, false, true])),
    ));
    let parent = row(fields, true);
    for (i, expected) in [(0, 17), (1, 23)] {
        let source_types = [argument(parent.clone()), ordinal(i)];
        let pair = trusted("__row_field", &source_types, None).unwrap();
        assert_eq!(
            pair.bound().selected.result_type,
            FunctionResultType::Scalar(FunctionValueType::new(DataType::Int32, true))
        );
        let FunctionArgument::Value {
            constant: Some(index),
            ..
        } = &source_types[1]
        else {
            unreachable!()
        };
        let inputs = [
            EvaluatedArgument::Column(&source),
            EvaluatedArgument::Constant(index),
        ];
        for kernel in kernels(&pair) {
            let mut runtime = instance(kernel);
            let output = runtime
                .evaluate_checked(
                    Selection::try_sparse(3, &[0, 1]).unwrap(),
                    &inputs,
                    &EvaluationRecorder::new(false, None),
                )
                .unwrap();
            assert_eq!(
                output.values().to_data(),
                Int32Array::from(vec![Some(expected), None]).to_data()
            );
            let empty = runtime
                .evaluate_checked(
                    Selection::try_sparse(3, &[]).unwrap(),
                    &inputs,
                    &EvaluationRecorder::new(false, None),
                )
                .unwrap();
            assert!(empty.values().is_empty());
        }
    }
    let required = row(vec![field("a", false), field("b", false)], false);
    let values: ArrayRef = Arc::new(StructArray::new(
        vec![field("a", false), field("b", false)].into(),
        vec![
            Arc::new(Int32Array::from(vec![17, 19])),
            Arc::new(Int32Array::from(vec![23, 29])),
        ],
        None,
    ));
    let types = [argument(required), ordinal(1)];
    let FunctionArgument::Value {
        constant: Some(index),
        ..
    } = &types[1]
    else {
        unreachable!()
    };
    for kernel in kernels(&trusted("__row_field", &types, None).unwrap()) {
        assert_eq!(
            kernel.contract().result_type(),
            &FunctionValueType::new(DataType::Int32, false)
        );
        let output = instance(kernel)
            .evaluate_checked(
                Selection::all(2),
                &[
                    EvaluatedArgument::Column(&values),
                    EvaluatedArgument::Constant(index),
                ],
                &EvaluationRecorder::new(false, None),
            )
            .unwrap()
            .values()
            .clone();
        assert_eq!(output.to_data(), Int32Array::from(vec![23, 29]).to_data());
    }
    for invalid in [
        ordinal(-1),
        ordinal(2),
        argument(FunctionValueType::new(DataType::Int32, false)),
        argument(FunctionValueType::new(DataType::Int64, false)),
        argument(FunctionValueType::new(DataType::Int32, true)),
    ] {
        assert!(trusted("__row_field", &[argument(parent.clone()), invalid], None).is_err());
    }
}

#[test]
fn row_unnest_binds_anonymous_and_repeated_fields_by_ordinal() {
    use novarocks_functions::{FunctionBindingRequest, FunctionKind};
    let fields = vec![
        field("x", false),
        field("", true),
        Field::new("x", DataType::Int64, false),
    ];
    let ty = FunctionValueType::new(
        DataType::List(Arc::new(Field::new(
            "item",
            DataType::Struct(fields.into()),
            true,
        ))),
        true,
    );
    let args = [FunctionArgument::Value {
        value_type: ty,
        constant: None,
    }];
    let bound = catalogue()
        .metadata()
        .resolve_bound_user(
            "unnest",
            FunctionKind::Table,
            FunctionBindingRequest {
                arguments: &args,
                logical_argument_count: 1,
                expected_result_type: None,
            },
            &CompileRecorder::new(None),
        )
        .unwrap();
    let FunctionResultType::Relation(outputs) = bound.selected.result_type else {
        panic!("relation")
    };
    assert_eq!(outputs.len(), 3);
    assert_eq!(outputs[0].data_type(), &DataType::Int32);
    assert_eq!(outputs[1].data_type(), &DataType::Int32);
    assert_eq!(outputs[2].data_type(), &DataType::Int64);
    assert!(outputs.iter().all(|ty| ty.nullable()));
}
