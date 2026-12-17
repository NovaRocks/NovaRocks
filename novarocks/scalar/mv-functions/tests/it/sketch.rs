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

use super::fixture::*;
use arrow_schema::{DataType, Field};
use novarocks_functions::{
    ConstantValidation, ConstantValue, FunctionArgument, FunctionValueType, MvSketchKernel,
    testkit::CompileRecorder,
};
use novarocks_scalar_types::CompilePhase;
use std::sync::Arc;

fn accuracy(number: f64) -> FunctionArgument {
    let value_type = FunctionValueType::new(DataType::Float64, false);
    let constant = ConstantValue::from_f64_bits(
        Arc::new(Field::new("accuracy", DataType::Float64, false)),
        value_type.clone(),
        number.to_bits(),
        ConstantValidation::INPUT_DERIVED,
        CompilePhase::FunctionSpecialization,
        &CompileRecorder::new(None),
    )
    .unwrap();
    FunctionArgument::Value {
        value_type,
        constant: Some(constant),
    }
}

#[test]
fn selected_sketch_layout_requires_original_precision_and_input_witness() {
    use DataType::{BinaryView, Boolean, Float64, Int64};
    use MvSketchKernel::*;
    let state = FunctionValueType::new(
        DataType::Struct(
            [
                Arc::new(Field::new("_sketch", BinaryView, false)),
                Arc::new(Field::new("_needs_repair", Boolean, false)),
            ]
            .into(),
        ),
        false,
    );
    let payload = FunctionValueType::new(BinaryView, false);
    let estimate = FunctionValueType::new(Int64, false);
    let insertions = || {
        vec![
            value(BinaryView, true),
            argument(state.clone()),
            value(Int64, true),
            value(Int64, false),
        ]
    };
    let mut append = insertions();
    append.push(value(Int64, true));
    let mut signed = insertions();
    signed.extend([value(Int64, false), value(Int64, true)]);
    for (route, mut args, expected) in [
        (TrinoAppendApply, append, &payload),
        (TrinoSignedApply, signed, &state),
        (
            TrinoRequireBinary,
            vec![value(BinaryView, true), value(Int64, true)],
            &payload,
        ),
        (
            TrinoFinish,
            vec![value(BinaryView, false), value(Int64, true)],
            &estimate,
        ),
    ] {
        assert_dependent(route.name(), route.function_id(), &args, expected, false);
        for number in [0.023, 0.024] {
            args.push(accuracy(number));
            assert_dependent(route.name(), route.function_id(), &args, expected, false);
            args.pop();
        }
        args.push(value(Float64, false));
        assert_rejected(route.name(), route.function_id(), &args);
        args.pop();
        args.push(accuracy(0.5));
        assert_rejected(route.name(), route.function_id(), &args);
        args.pop();
        args.pop();
        assert_rejected(route.name(), route.function_id(), &args);
    }
}
