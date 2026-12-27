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

use arrow_schema::DataType;
use novarocks_functions::*;
use novarocks_scalar_types::{CompileControlError, CompilePhase, PureCompileControl};
use std::sync::Mutex;

const CAUSES: [CompileControlError; 3] = [
    CompileControlError::Cancelled,
    CompileControlError::DeadlineExceeded,
    CompileControlError::ResourceExhausted,
];
#[derive(Default)]
struct Control {
    trace: Mutex<Vec<u32>>,
    refusal: Option<(usize, CompileControlError)>,
}
impl PureCompileControl for Control {
    fn checkpoint(&self, phase: CompilePhase, units: u32) -> Result<(), CompileControlError> {
        assert_eq!(phase, CompilePhase::FunctionSpecialization);
        assert!(units <= 256);
        let mut trace = self.trace.lock().unwrap();
        let at = trace.len();
        if let Some((stop, _)) = self.refusal {
            assert!(at <= stop, "no callback after first refusal");
        }
        trace.push(units);
        match self.refusal.clone() {
            Some((stop, cause)) if stop == at => Err(cause),
            _ => Ok(()),
        }
    }
}
fn request(arguments: &[FunctionArgument]) -> FunctionBindingRequest<'_> {
    FunctionBindingRequest {
        arguments,
        logical_argument_count: arguments.len(),
        expected_result_type: None,
    }
}
fn prefixes(call: impl Fn(&Control) -> Result<(), FunctionBindingError>, success: bool) {
    let baseline = Control::default();
    let original = call(&baseline);
    assert_eq!(original.is_ok(), success);
    let trace = baseline.trace.lock().unwrap().clone();
    assert_eq!(trace.first(), Some(&0));
    if success {
        assert!(trace.len() >= 2);
        assert!(trace.iter().any(|units| *units > 0));
    } else {
        // A semantic refusal can precede the first flush. Do not manufacture
        // an outer footer; an armed later callback must not replace the cause.
        for cause in CAUSES {
            let control = Control {
                trace: Mutex::new(vec![]),
                refusal: Some((trace.len(), cause)),
            };
            assert_eq!(call(&control).unwrap_err(), *original.as_ref().unwrap_err());
            assert_eq!(*control.trace.lock().unwrap(), trace);
        }
    }
    for stop in 0..trace.len() {
        for cause in CAUSES {
            let control = Control {
                trace: Mutex::new(vec![]),
                refusal: Some((stop, cause.clone())),
            };
            assert!(
                matches!(call(&control), Err(FunctionBindingError::Control(actual)) if actual == cause)
            );
            assert_eq!(*control.trace.lock().unwrap(), trace[..=stop]);
        }
    }
}

#[test]
fn aggregate_state_argument_contract_is_authored_and_revalidated_by_exact_owner() {
    use novarocks_scalar_types::AggregateStateArgumentContract::{
        ExactSignature, ValueRootNullabilityIndependent,
    };
    let catalog = crate::catalogue::builtin_engine_function_catalog();
    for (name, contract) in [
        ("count", ValueRootNullabilityIndependent),
        ("min", ValueRootNullabilityIndependent),
        ("max", ValueRootNullabilityIndependent),
        ("sum", ExactSignature),
        ("avg", ExactSignature),
        ("array_agg", ExactSignature),
    ] {
        for nullable in [false, true] {
            let arguments = [FunctionArgument::Value {
                value_type: FunctionValueType::new(DataType::Int64, nullable),
                constant: None,
            }];
            let resolved = catalog
                .resolve_bound_user(
                    name,
                    FunctionKind::Aggregate,
                    request(&arguments),
                    &Control::default(),
                )
                .unwrap();
            assert_eq!(
                resolved.selected.argument_types[0],
                arguments[0].argument_type()
            );
            assert_eq!(
                resolved
                    .selected
                    .aggregate
                    .as_ref()
                    .unwrap()
                    .state_argument_contract,
                contract
            );
            let declaration = catalog
                .definition_by_id(&resolved.function_id)
                .unwrap()
                .binding_declaration()
                .unwrap();
            assert_eq!(
                declaration
                    .overloads()
                    .iter()
                    .find(|item| item.identity == resolved.selected.overload)
                    .unwrap()
                    .aggregate
                    .as_ref()
                    .unwrap()
                    .state_argument_contract,
                contract
            );
            let validate = |selected: &FunctionBindingSelection, control: &Control| {
                catalog.validate_frozen_selection(
                    &resolved.function_id,
                    resolved.kind,
                    selected,
                    request(&arguments),
                    control,
                )
            };
            prefixes(|control| validate(&resolved.selected, control), true);
            let mut forged = resolved.selected.clone();
            forged.aggregate.as_mut().unwrap().state_argument_contract = match contract {
                ExactSignature => ValueRootNullabilityIndependent,
                ValueRootNullabilityIndependent => ExactSignature,
            };
            prefixes(|control| validate(&forged, control), false);
        }
    }
}
