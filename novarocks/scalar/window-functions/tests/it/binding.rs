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

//! Check signature selection before SQL reconciles a window source and default.
use arrow_schema::DataType;
use novarocks_functions::{
    FunctionArgument, FunctionArgumentType, FunctionBindingRequest, FunctionKind,
    FunctionValueType, binding_test_control, testkit::bundle_metadata,
};
use novarocks_scalar_types::ValueLogicalType;
use novarocks_window_functions::WindowFunctions;

fn value(value_type: FunctionValueType) -> FunctionArgument {
    FunctionArgument::Value {
        value_type,
        constant: None,
    }
}

fn request(arguments: &[FunctionArgument]) -> FunctionBindingRequest<'_> {
    FunctionBindingRequest {
        arguments,
        logical_argument_count: arguments.len(),
        expected_result_type: None,
    }
}

#[test]
fn offset_signatures_replay_original_domains_and_independent_default() {
    let catalog = bundle_metadata(&[&WindowFunctions]);
    let control = binding_test_control();
    let json = FunctionValueType::try_with_logical_type(
        DataType::LargeBinary,
        true,
        ValueLogicalType::Json,
    )
    .unwrap();
    let plain = FunctionValueType::new(DataType::LargeBinary, false);
    for (name, offset, nullable) in [
        ("lead", DataType::Int32, false),
        ("lag", DataType::Int16, true),
    ] {
        let args = [
            value(json.clone()),
            value(FunctionValueType::new(offset, nullable)),
            value(plain.clone()),
        ];
        let binding = catalog
            .resolve_bound_user(name, FunctionKind::Window, request(&args), control)
            .unwrap();
        let targets = &binding.selected.argument_types;
        assert_eq!(targets[0], FunctionArgumentType::Value(json.clone()));
        assert_eq!(
            targets[1],
            FunctionArgumentType::Value(FunctionValueType::new(DataType::Int64, nullable))
        );
        assert_eq!(
            targets[2],
            FunctionArgumentType::Value(FunctionValueType::new(DataType::BinaryView, false))
        );
        // Frozen replay consumes the expressions after implicit coercion.
        let select = |inputs: &[FunctionArgument]| {
            catalog.select_exact_overload_observed(
                &binding.function_id,
                FunctionKind::Window,
                &binding.selected.overload,
                request(inputs),
                control,
            )
        };
        assert!(matches!(
            select(&args),
            Err(novarocks_functions::FunctionBindingError::InvalidBinding(_))
        ));
        let materialized = [
            value(json.clone()),
            value(FunctionValueType::new(DataType::Int64, nullable)),
            value(FunctionValueType::new(DataType::BinaryView, false)),
        ];
        let replay = select(&materialized).unwrap();
        assert_eq!(*replay, binding.selected);
    }
    for (source, offset) in [(json.clone(), plain.clone()), (plain, json)] {
        let args = [value(source), value(offset)];
        assert!(
            catalog
                .resolve_bound_user("lead", FunctionKind::Window, request(&args), control)
                .is_err()
        );
    }
}

mod fixtures;
mod frame_values;
mod offset;
mod ranking;
