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

use arrow::datatypes::{DataType, Field};
use novarocks_plan_codec::{
    physical_binding_v2::{
        ArgumentTypeIds, BindingSource, FunctionBindingInput, ResultTypeIds,
        encode_function_bindings,
        testkit::{
            encode::{Control, SOURCE, check_prefix, limits, scalar},
            type_limits,
        },
    },
    physical_type_v2::encode_type_table_sources,
};
use novarocks_scalar_types::{
    FunctionArgumentType, FunctionKind, FunctionValueType, ValueLogicalType,
};
use std::{collections::HashMap, sync::Arc};

#[test]
fn binding_shape_missing_ids_and_full_type_disagreements_refuse() {
    let int = FunctionValueType::new(DataType::Int64, true);
    let nested = |value: &str| {
        FunctionValueType::new(
            DataType::Struct(
                vec![Arc::new(
                    Field::new(value, DataType::Int64, true)
                        .with_metadata(HashMap::from([("id".into(), value.into())])),
                )]
                .into(),
            ),
            true,
        )
    };
    let values = [
        (0, int.clone()),
        (3, nested("original")),
        (
            4,
            FunctionValueType::new(DataType::FixedSizeBinary(16), true),
        ),
    ];
    let types =
        encode_type_table_sources(&values, &[], type_limits(), &Control::default()).unwrap();
    let args = [ArgumentTypeIds::Value(0)];
    for source_type in [
        FunctionValueType::new(DataType::Int64, false),
        FunctionValueType::new(DataType::Int32, true),
        FunctionValueType::try_with_logical_type(
            DataType::FixedSizeBinary(16),
            true,
            ValueLogicalType::Uuid,
        )
        .unwrap(),
    ] {
        let source = scalar(
            FunctionKind::Scalar,
            vec![FunctionArgumentType::Value(source_type)],
            int.clone(),
        );
        let inputs = [FunctionBindingInput {
            id: 0,
            source: BindingSource::Scalar(&source),
            arguments: &args,
            result: ResultTypeIds::Scalar(0),
        }];
        assert!(
            encode_function_bindings(&types, &inputs, SOURCE, limits(), &Control::default())
                .is_err()
        );
    }
    let source = scalar(FunctionKind::Scalar, vec![], nested("different"));
    for result in [
        ResultTypeIds::Scalar(3),
        ResultTypeIds::Scalar(u32::MAX),
        ResultTypeIds::Relation(&[]),
    ] {
        let inputs = [FunctionBindingInput {
            id: 0,
            source: BindingSource::Scalar(&source),
            arguments: &[],
            result,
        }];
        assert!(
            encode_function_bindings(&types, &inputs, SOURCE, limits(), &Control::default())
                .is_err()
        );
    }
    let source = scalar(FunctionKind::Table, vec![], int);
    let inputs = [FunctionBindingInput {
        id: 0,
        source: BindingSource::Scalar(&source),
        arguments: &[],
        result: ResultTypeIds::Scalar(0),
    }];
    assert!(
        encode_function_bindings(&types, &inputs, SOURCE, limits(), &Control::default()).is_err()
    );
    let source = scalar(
        FunctionKind::Scalar,
        vec![FunctionArgumentType::Value(
            FunctionValueType::try_with_logical_type(
                DataType::FixedSizeBinary(16),
                true,
                ValueLogicalType::Uuid,
            )
            .unwrap(),
        )],
        values[0].1.clone(),
    );
    let ids = [ArgumentTypeIds::Value(4)];
    let inputs = [FunctionBindingInput {
        id: 0,
        source: BindingSource::Scalar(&source),
        arguments: &ids,
        result: ResultTypeIds::Scalar(0),
    }];
    assert!(
        encode_function_bindings(&types, &inputs, SOURCE, limits(), &Control::default()).is_err()
    );
    let wrong_shape = [ArgumentTypeIds::Lambda {
        parameters: &[],
        result: 0,
    }];
    let inputs = [FunctionBindingInput {
        arguments: &wrong_shape,
        ..inputs[0]
    }];
    assert!(
        encode_function_bindings(&types, &inputs, SOURCE, limits(), &Control::default()).is_err()
    );
}

#[test]
fn actual_binding_encode_every_boundary_preserves_three_causes_and_ordinary_tail() {
    let values = [(0, FunctionValueType::new(DataType::Int64, true))];
    let types =
        encode_type_table_sources(&values, &[], type_limits(), &Control::default()).unwrap();
    let source = scalar(FunctionKind::Scalar, vec![], values[0].1.clone());
    let inputs: Vec<_> = (0..320)
        .map(|id| FunctionBindingInput {
            id,
            source: BindingSource::Scalar(&source),
            arguments: &[],
            result: ResultTypeIds::Scalar(0),
        })
        .collect();
    let good = Control::default();
    let result = encode_function_bindings(&types, &inputs, SOURCE, limits(), &good).unwrap();
    assert_eq!(result.as_wire().len(), 320);
    assert!(
        good.trace
            .lock()
            .unwrap()
            .iter()
            .any(|(_, units)| *units == 256)
    );
    check_prefix(
        |control| {
            encode_function_bindings(&types, &inputs, SOURCE, limits(), control)
                .map(|value| value.into_wire())
        },
        true,
    );
    let bad = [FunctionBindingInput {
        id: 0,
        source: BindingSource::Scalar(&source),
        arguments: &[],
        result: ResultTypeIds::Scalar(u32::MAX),
    }];
    check_prefix(
        |control| {
            encode_function_bindings(&types, &bad, SOURCE, limits(), control)
                .map(|value| value.into_wire())
        },
        false,
    );
}
