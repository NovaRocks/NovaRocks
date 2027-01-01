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

fn catalog() -> novarocks_functions::EngineFunctionCatalog {
    novarocks_functions::testkit::bundle_metadata(&[&novarocks_value_functions::ValueFunctions])
}
use arrow_schema::{DataType, Field};
use novarocks_functions::{
    FunctionArgument, FunctionBindingError, FunctionBindingRequest, FunctionKind, FunctionValueType,
};
use novarocks_scalar_types::{
    CompileControlError, CompilePhase, PureCompileControl, ValueLogicalType,
};
use std::sync::{Arc, Mutex};

struct Control {
    seen: Mutex<Vec<(CompilePhase, u32)>>,
    stop: Option<usize>,
    error: CompileControlError,
}
impl Control {
    fn new(stop: Option<usize>, error: CompileControlError) -> Self {
        Self {
            seen: Mutex::new(Vec::new()),
            stop,
            error,
        }
    }
    fn seen(&self) -> Vec<(CompilePhase, u32)> {
        self.seen.lock().unwrap().clone()
    }
}
impl PureCompileControl for Control {
    fn checkpoint(&self, phase: CompilePhase, work: u32) -> Result<(), CompileControlError> {
        let mut seen = self.seen.lock().unwrap();
        seen.push((phase, work));
        if self.stop == Some(seen.len()) {
            Err(self.error.clone())
        } else {
            Ok(())
        }
    }
}
fn value(ty: FunctionValueType) -> FunctionArgument {
    FunctionArgument::Value {
        value_type: ty,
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
fn wide_values() -> Vec<FunctionArgument> {
    (0..320)
        .map(|_| value(FunctionValueType::new(DataType::Int64, false)))
        .collect()
}
#[test]
fn exact_scalar_signature_passes_use_the_original_control() {
    let catalog = catalog();
    let args = wide_values();
    let bind = |control: &dyn PureCompileControl| {
        catalog.resolve_bound_user("coalesce", FunctionKind::Scalar, request(&args), control)
    };
    let baseline = Control::new(None, CompileControlError::Cancelled);
    let bound = bind(&baseline).unwrap();
    let selected = bound.selected;
    let replay = |control: &dyn PureCompileControl| {
        catalog.resolve_bound_trusted_at_overload(
            &bound.function_id,
            FunctionKind::Scalar,
            &selected.overload,
            request(&args),
            control,
        )
    };
    assert_eq!(selected.argument_types.len(), 320);
    let seen = baseline.seen();
    let interior = seen.iter().position(|(_, work)| *work == 256).unwrap() + 1;
    for stop in [1, interior, seen.len()] {
        for error in [
            CompileControlError::Cancelled,
            CompileControlError::DeadlineExceeded,
            CompileControlError::ResourceExhausted,
        ] {
            let control = Control::new(Some(stop), error.clone());
            assert!(
                matches!(bind(&control),Err(FunctionBindingError::Control(actual)) if actual==error)
            );
        }
    }
    let baseline = Control::new(None, CompileControlError::Cancelled);
    assert_eq!(replay(&baseline).unwrap().selected, selected);
    let stop = baseline.seen().len();
    let control = Control::new(Some(stop), CompileControlError::DeadlineExceeded);
    assert!(matches!(
        replay(&control),
        Err(FunctionBindingError::Control(
            CompileControlError::DeadlineExceeded
        ))
    ));
}

#[test]
fn source_type_resource_failure_is_typed_and_domain_is_never_inferred() {
    let catalog = catalog();
    let field = Field::new("item", DataType::Int64, true).with_metadata(
        (0..257)
            .map(|i| (format!("k{i}"), "v".into()))
            .collect::<std::collections::HashMap<String, String>>(),
    );
    let args = [value(FunctionValueType::from_legacy_declared_projection(
        DataType::List(Arc::new(field)),
        false,
    ))];
    assert!(
        catalog
            .resolve_bound_user(
                "coalesce",
                FunctionKind::Scalar,
                request(&args),
                novarocks_functions::binding_test_control()
            )
            .is_ok(),
        "source annotation resources are checked by source ingress"
    );
    assert!(
        FunctionValueType::try_with_logical_type(DataType::Int64, false, ValueLogicalType::Json,)
            .is_err()
    );
}

#[test]
fn scalar_request_value_lambda_gate_preserves_original_refusal_and_control_prefix() {
    let catalog = catalog();
    // The scalar request gate reads Value and Lambda channels in source order.
    // Every request profile is validated first; a Lambda is never projected
    // into a value carrier or silently skipped by the borrowed view.
    for ordinal in [0, 160, 319] {
        let mut args = wide_values();
        args[ordinal] = FunctionArgument::Lambda {
            parameter_types: novarocks_scalar_types::FunctionParameterTypes::from_pure_boxed(
                Box::new([]),
            ),
            result_type: FunctionValueType::new(DataType::Int64, false),
        };
        let bind = |control: &dyn PureCompileControl| {
            catalog.resolve_bound_user("coalesce", FunctionKind::Scalar, request(&args), control)
        };
        let baseline = Control::new(None, CompileControlError::Cancelled);
        assert!(matches!(
            bind(&baseline),
            Err(FunctionBindingError::NoMatchingOverload)
        ));
        let seen = baseline.seen();
        let interior = seen.iter().position(|(_, units)| *units == 256).unwrap() + 1;
        for stop in [1, interior, seen.len()] {
            for cause in [
                CompileControlError::Cancelled,
                CompileControlError::DeadlineExceeded,
                CompileControlError::ResourceExhausted,
            ] {
                let control = Control::new(Some(stop), cause.clone());
                assert!(
                    matches!(bind(&control), Err(FunctionBindingError::Control(actual)) if actual == cause)
                );
                assert_eq!(control.seen(), seen[..stop]);
            }
        }
    }
}

#[test]
fn real_unknown_binding_and_resolver_errors_precede_armed_completion_control() {
    let catalog = catalog();
    for source in [
        CompileControlError::Cancelled,
        CompileControlError::DeadlineExceeded,
        CompileControlError::ResourceExhausted,
        CompileControlError::from_domain(
            novarocks_scalar_types::owned_resources::layout::LayoutResourceError::Arithmetic,
        ),
    ] {
        let control = Control::new(Some(2), source.clone());
        assert!(matches!(
            catalog.resolve_bound_user(
                "fixture_missing_first_cause",
                FunctionKind::Scalar,
                request(&[]),
                &control
            ),
            Err(FunctionBindingError::UnknownFunction)
        ));
        assert_eq!(control.seen(), [(CompilePhase::FunctionSpecialization, 0)]);
        let control = Control::new(Some(1), source.clone());
        assert!(
            matches!(catalog.resolve_bound_user("fixture_missing_first_cause",FunctionKind::Scalar,request(&[]),&control),Err(FunctionBindingError::Control(actual)) if actual==source)
        );
    }
}

#[test]
fn control_signatures_keep_widening_and_exact_common_targets() {
    use arrow_schema::DataType::{Boolean, Float64, Int8, Int64};
    use novarocks_functions::{FunctionArgumentType, FunctionResultType, binding_test_control};
    let catalog = catalog();
    for (name, types, expected) in [
        ("coalesce", vec![Int8, Int64], Int64),
        ("if", vec![Boolean, Int8, Int64], Int64),
        ("coalesce", vec![Int8, Float64], Float64),
        ("coalesce", vec![Int64, Int64, Int64], Int64),
    ] {
        let args = types
            .into_iter()
            .map(|ty| value(FunctionValueType::new(ty, true)))
            .collect::<Vec<_>>();
        let binding = catalog
            .resolve_bound_user(
                name,
                FunctionKind::Scalar,
                request(&args),
                binding_test_control(),
            )
            .unwrap();
        let FunctionResultType::Scalar(result) = &binding.selected.result_type else {
            panic!("scalar result")
        };
        assert_eq!(result.data_type(), &expected);
        for (index, arg) in binding.selected.argument_types.iter().enumerate() {
            let FunctionArgumentType::Value(target) = arg else {
                panic!("value target")
            };
            let source_is_condition = name == "if" && index == 0;
            assert_eq!(
                target.data_type(),
                if source_is_condition {
                    &Boolean
                } else {
                    &expected
                }
            );
        }
    }
}
