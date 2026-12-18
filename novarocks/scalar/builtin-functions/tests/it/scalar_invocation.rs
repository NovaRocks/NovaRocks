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

use arrow_schema::{DataType, Field};
use novarocks_builtin_functions::build_builtin_engine_function_catalog;
use novarocks_builtin_functions::testkit::shared_installed_builtin_owner_catalogue;
use novarocks_collection_functions::array_projection_diagnostic_private_test_catalog;
use novarocks_functions::ConstantPolicy;
use novarocks_functions::ConstantValue;
use novarocks_functions::FunctionArgument;
use novarocks_functions::FunctionBindingRequest;
use novarocks_functions::FunctionKind;
use novarocks_functions::FunctionResultType;
use novarocks_functions::PureKernelAbi;
use novarocks_functions::PurePreparationSource;
use novarocks_functions::testkit::CallBinding;
use novarocks_functions::testkit::CallCase;
use novarocks_functions::testkit::ControlEvent;
use novarocks_functions::testkit::PreparedCallPair;
use novarocks_functions::testkit::check_compile;
use novarocks_scalar_types::{
    CompileControlError, CompilePhase, FunctionValueType, PureCompileControl,
};
use std::sync::Arc;

struct Control;
impl PureCompileControl for Control {
    fn checkpoint(&self, _: CompilePhase, _: u32) -> Result<(), CompileControlError> {
        Ok(())
    }
}

#[test]
fn scalar_invocation_three_compile_causes_remain_typed_at_actual_declaration_loan() {
    let policy = ConstantPolicy {
        max_rows: 16,
        max_array_nodes: 128,
        max_logical_elements: 1024,
        max_retained_buffer_bytes: 1 << 20,
        max_type_depth: 64,
        max_type_nodes: 4096,
        max_dictionary_depth: 64,
        max_metadata_bytes: 1 << 20,
        max_library_validation_work: 1 << 20,
        max_library_validation_bytes: 1 << 20,
    };
    let source = FunctionValueType::new(
        DataType::List(Arc::new(Field::new(
            "item",
            DataType::Struct(vec![Arc::new(Field::new("ID", DataType::Int32, true))].into()),
            true,
        ))),
        true,
    );
    let name_type = FunctionValueType::new(DataType::Utf8, false);
    let name = ConstantValue::from_utf8(
        Arc::new(name_type.try_to_field("actual field name").unwrap()),
        name_type.clone(),
        "id",
        policy,
        CompilePhase::Validate,
        &Control,
    )
    .unwrap();
    let builtin = build_builtin_engine_function_catalog().unwrap();
    let random = builtin
        .resolve_bound_user(
            "rand",
            FunctionKind::Scalar,
            FunctionBindingRequest {
                arguments: &[],
                logical_argument_count: 0,
                expected_result_type: None,
            },
            &Control,
        )
        .unwrap();
    let FunctionResultType::Scalar(random_type) = random.selected.result_type else {
        panic!("RAND tail has its real scalar result type");
    };
    // The original Direct profile passed the source and folded field name
    // followed by its actual RAND tail, even on the no-argument failure path.
    let arguments = [
        FunctionArgument::Value {
            value_type: source,
            constant: None,
        },
        FunctionArgument::Value {
            value_type: name_type,
            constant: Some(name),
        },
        FunctionArgument::Value {
            value_type: random_type,
            constant: None,
        },
    ];
    let functions = array_projection_diagnostic_private_test_catalog(
        &novarocks_value_functions::ValueFunctions,
    );
    let request = FunctionBindingRequest {
        arguments: &arguments,
        logical_argument_count: arguments.len(),
        expected_result_type: None,
    };
    let binding = check_compile(
        |control| {
            CallBinding::User("__array_struct_subfield").bind(
                &functions,
                FunctionKind::Scalar,
                request,
                control,
            )
        },
        succeeds,
    )
    .unwrap();
    assert!(!binding.baseline.events.is_empty());
    let bound = binding.outcome.unwrap();
    assert_eq!(
        bound.function_id.as_str(),
        "builtin.scalar/__array_struct_subfield/v1"
    );
    let report = check_compile(
        |control| {
            functions.pure_overload_declaration_observed(
                &bound.function_id,
                FunctionKind::Scalar,
                &bound.selected.overload,
                control,
            )
        },
        |outcome| {
            let declaration = outcome
                .as_ref()
                .map_err(|error| format!("expected the selected declaration, got {error}"))?;
            assert_eq!(
                declaration.implementation().abi,
                PureKernelAbi::ScalarInvocationV1
            );
            assert_eq!(
                declaration.implementation().overload,
                bound.selected.overload
            );
            Ok(())
        },
    )
    .unwrap();
    assert!(!report.baseline.events.is_empty());
    assert!(report.baseline.events.iter().all(|event| matches!(
        event,
        ControlEvent::Compile {
            phase: CompilePhase::FunctionSpecialization,
            ..
        }
    )));
    assert_eq!(report.replays.len(), report.baseline.events.len() * 3);
}

fn succeeds<T, E: std::fmt::Debug>(outcome: &Result<T, E>) -> Result<(), String> {
    outcome
        .as_ref()
        .map(|_| ())
        .map_err(|error| format!("expected the compile operation to succeed, got {error:?}"))
}

#[test]
fn call_case_keeps_one_bound_signature_through_both_production_preparations() {
    let catalogue = shared_installed_builtin_owner_catalogue();
    let arguments = [FunctionArgument::Value {
        value_type: FunctionValueType::new(DataType::Int64, false),
        constant: None,
    }];
    let call = CallCase::scalar(
        "abs routes",
        &catalogue,
        CallBinding::User("abs"),
        &arguments,
    );
    let binding = check_compile(|control| call.bind(control), succeeds).unwrap();
    assert!(!binding.baseline.events.is_empty());
    let bound = binding.outcome.unwrap();
    assert_eq!(bound.function_id.as_str(), "builtin.scalar/abs/v1");
    let fresh = check_compile(|control| call.prepare_fresh(&bound, control), succeeds).unwrap();
    assert!(!fresh.baseline.events.is_empty());
    let fresh = fresh.outcome.unwrap();
    let frozen = check_compile(
        |control| call.prepare_frozen(&bound, fresh.call_contract().effects(), control),
        succeeds,
    )
    .unwrap();
    assert!(!frozen.baseline.events.is_empty());
    let pair = PreparedCallPair::try_new(bound, fresh, frozen.outcome.unwrap()).unwrap();

    assert_eq!(pair.fresh().source(), PurePreparationSource::Fresh);
    assert_eq!(pair.frozen().source(), PurePreparationSource::Frozen);
    assert_eq!(pair.fresh().call_contract(), pair.frozen().call_contract());
    assert_eq!(
        pair.fresh().implementation(),
        pair.frozen().implementation()
    );
    for prepared in [pair.fresh(), pair.frozen()] {
        assert!(Arc::ptr_eq(
            &pair.bound().selected,
            prepared.call_contract().selected_owner()
        ));
        assert_eq!(
            prepared.call_contract().selected().result_type,
            FunctionResultType::Scalar(FunctionValueType::new(DataType::Int64, false))
        );
    }
}
