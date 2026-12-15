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
use novarocks_builtin_functions::builtin_engine_function_catalog;
use novarocks_functions::{
    FunctionArgument, FunctionBindingError, FunctionBindingRequest, FunctionKind, FunctionValueType,
};
use novarocks_scalar_types::{CompileControlError, CompilePhase, PureCompileControl};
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
fn actual_scalar_dynamic_aggregate_table_families_preserve_original_controls() {
    let catalog = builtin_engine_function_catalog();
    for (name, kind, args, trusted) in [
        ("coalesce", FunctionKind::Scalar, wide_values(), false),
        ("__array_literal", FunctionKind::Scalar, wide_values(), true),
        ("sum", FunctionKind::Aggregate, wide_values(), false),
        (
            "unnest",
            FunctionKind::Table,
            (0..320)
                .map(|_| {
                    value(FunctionValueType::from_legacy_declared_projection(
                        DataType::List(Arc::new(Field::new("item", DataType::Int64, true))),
                        false,
                    ))
                })
                .collect(),
            false,
        ),
    ] {
        let bind = |control: &dyn PureCompileControl| {
            if trusted {
                catalog.resolve_bound_trusted(name, kind, request(&args), control)
            } else {
                catalog.resolve_bound_user(name, kind, request(&args), control)
            }
        };
        let baseline = Control::new(None, CompileControlError::Cancelled);
        let result = bind(&baseline);
        if name == "sum" {
            assert!(matches!(
                result,
                Err(FunctionBindingError::NoMatchingOverload)
            ));
        } else {
            assert!(result.is_ok(), "{name}: {result:?}");
        }
        let seen = baseline.seen();
        let interior = seen
            .iter()
            .position(|(_, work)| *work == 256)
            .expect("actual wide source loop must observe 256 work")
            + 1;
        assert!(
            seen.iter().all(
                |(phase, work)| *phase == CompilePhase::FunctionSpecialization && *work <= 256
            )
        );
        for stop in [1, interior, seen.len()] {
            for error in [
                CompileControlError::Cancelled,
                CompileControlError::DeadlineExceeded,
                CompileControlError::ResourceExhausted,
            ] {
                let control = Control::new(Some(stop), error.clone());
                assert!(
                    matches!(bind(&control),Err(FunctionBindingError::Control(actual)) if actual==error),
                    "{name} stop {stop}"
                );
                assert_eq!(control.seen().len(), stop);
            }
        }
    }
}

#[test]
fn frozen_family_validation_observes_actual_channels_and_completed_tail() {
    let catalog = builtin_engine_function_catalog();
    let args = wide_values();
    for name in ["coalesce", "__array_literal"] {
        let bound = catalog
            .resolve_bound_trusted(
                name,
                FunctionKind::Scalar,
                request(&args),
                &Control::new(None, CompileControlError::Cancelled),
            )
            .unwrap();
        let baseline = Control::new(None, CompileControlError::Cancelled);
        catalog
            .validate_bound(&bound, request(&args), &baseline)
            .unwrap();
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
                    matches!(catalog.validate_bound(&bound,request(&args),&control),Err(FunctionBindingError::Control(actual)) if actual==error)
                );
                assert_eq!(control.seen().len(), stop);
            }
        }
    }
}
