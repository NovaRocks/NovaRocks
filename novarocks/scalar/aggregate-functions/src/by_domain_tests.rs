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
use novarocks_scalar_types::*;
use std::sync::Arc;
struct Compile(Option<CompileControlError>);
impl PureCompileControl for Compile {
    fn checkpoint(&self, _: CompilePhase, work: u32) -> Result<(), CompileControlError> {
        assert!(work <= 256);
        self.0.clone().map_or(Ok(()), Err)
    }
}
const COMPILE: Compile = Compile(None);
fn value_type(data_type: DataType) -> FunctionValueType {
    FunctionValueType::from_legacy_declared_projection(data_type, false)
}
fn aggregate_options(phase: AggregateKernelPhase) -> AggregatePreparationOptions {
    AggregatePreparationOptions {
        state_interpretation: None,
        phase,
        distinct: false,
        order_keys: Arc::from([]),
        state_input_type: None,
    }
}
fn window_options() -> WindowCallOptions {
    WindowCallOptions::try_new(
        Some(WindowFrame {
            units: WindowFrameUnits::Rows,
            start: WindowBound::UnboundedPreceding,
            end: WindowBound::CurrentRow,
            exclusion: WindowFrameExclusion::NoOthers,
        }),
        false,
        &COMPILE,
    )
    .unwrap()
}
#[test]
fn color_is_an_equality_key_and_payload_but_cannot_order_extrema() {
    let catalog = crate::catalogue::build_builtin_engine_function_catalog().unwrap();
    let binds = |name: &str, types: &[&FunctionValueType]| {
        let arguments: Vec<_> = types
            .iter()
            .map(|&ty| FunctionArgument::Value {
                value_type: ty.clone(),
                constant: None,
            })
            .collect();
        let request = FunctionBindingRequest {
            arguments: &arguments,
            logical_argument_count: arguments.len(),
            expected_result_type: None,
        };
        catalog
            .resolve_bound_user(name, FunctionKind::Aggregate, request, &COMPILE)
            .is_ok()
    };
    let color =
        FunctionValueType::try_with_logical_type(DataType::Int32, true, ValueLogicalType::Color)
            .unwrap();
    let integer = value_type(DataType::Int32);
    let list = novarocks_functions::signature::declared_list(&color, true).unwrap();
    assert!(binds("histogram", &[&color]));
    assert!(binds("map_agg", &[&color, &integer]));
    for key in [&color, &list] {
        for name in ["min", "max"] {
            assert!(!binds(name, &[key]));
        }
        for name in ["min_by", "max_by"] {
            assert!(!binds(name, &[&integer, key]));
            assert!(binds(name, &[key, &integer]));
        }
    }
}

#[test]
fn c02_p1_preparation_by_domains_follow_the_same_registered_owner_use_point() {
    for name in ["max_by", "min_by"] {
        for frozen in [false, true] {
            for window_first in [false, true] {
                let catalog = crate::catalogue::build_builtin_engine_function_catalog().unwrap();
                let arguments = [DataType::LargeUtf8, DataType::Utf8].map(|data_type| {
                    FunctionArgument::Value {
                        value_type: FunctionValueType::new(data_type, true),
                        constant: None,
                    }
                });
                let request = FunctionBindingRequest {
                    arguments: &arguments,
                    logical_argument_count: 2,
                    expected_result_type: None,
                };
                let bound = catalog
                    .resolve_bound_user(name, FunctionKind::Aggregate, request, &COMPILE)
                    .unwrap();
                let selected = Arc::new(bound.selected);
                let declaration = catalog
                    .definition(name, FunctionKind::Aggregate)
                    .unwrap()
                    .binding_declaration()
                    .unwrap()
                    .effect_declaration(&selected.overload)
                    .unwrap();
                let context = novarocks_scalar_types::RelationEffectContext::call(
                    novarocks_scalar_types::RelationCallId::new(7),
                );
                let parameters = SemanticParameters::default();
                let uses = [Some(ExpressionUseId::new(8)), Some(ExpressionUseId::new(9))];
                let input = CallEffectInput {
                    function_id: &bound.function_id,
                    kind: FunctionKind::Aggregate,
                    selected: &selected,
                    request,
                    argument_uses: novarocks_functions::CallArgumentUses::SelectedChannels(&uses),
                    context: context.into(),
                    parameters: &parameters,
                    environment: &[],
                    decimal_overflow_policy: DecimalOverflowPolicy::ReportError,
                    proof_scope: CallProofScope::Relation(context.identity),
                };
                let effects = CallEffects {
                    value_stability: declaration.value_stability,
                    own_row_error: declaration.own_row_error,
                    failure_behavior: declaration.failure_behavior,
                    null_behavior: declaration.null_behavior.clone(),
                    argument_control: declaration.argument_control,
                    instance_state: declaration.instance_state,
                    observable_effects: declaration.observable_effects,
                    environment: Box::default(),
                    proof_scope: input.proof_scope,
                };
                for window in [window_first, !window_first] {
                    let preparation = if window {
                        PureCallPreparation::AggregateWindow {
                            arguments: ScopedRelationalEffects::pure_value(context),
                            options: AggregateWindowPreparationOptions {
                                aggregate: aggregate_options(AggregateKernelPhase::Single),
                                window: window_options(),
                            },
                        }
                    } else {
                        PureCallPreparation::Aggregate {
                            arguments: ScopedRelationalEffects::pure_value(context),
                            options: aggregate_options(AggregateKernelPhase::Single),
                        }
                    };
                    // Exercise the installed public frozen/fresh author at the
                    // original aggregate or window preparation use point.
                    let result = if frozen {
                        catalog.prepare_frozen_selected(
                            input,
                            selected.clone(),
                            &effects,
                            preparation,
                            &COMPILE,
                        )
                    } else {
                        catalog.prepare_fresh_selected(
                            input,
                            selected.clone(),
                            preparation,
                            &COMPILE,
                        )
                    };
                    if window {
                        let result = result.unwrap();
                        let PreparedPureKernel::Window(prepared) = result.prepared() else {
                            panic!("window handle");
                        };
                        assert_eq!(
                            prepared.contract().aggregate().unwrap().phase(),
                            AggregateKernelPhase::Single
                        );
                        assert_eq!(prepared.contract().call().selected(), selected.as_ref());
                    } else {
                        let expected = format!(
                            "{} has no installed max_by/min_by input profile for {}",
                            bound.function_id.as_str(),
                            "[Value(FunctionValueType { data_type: LargeUtf8, nullable: true, logical_type: Physical }), Value(FunctionValueType { data_type: Utf8, nullable: true, logical_type: Physical })]"
                        );
                        assert!(
                            matches!(&result, Err(FunctionSpecializationFailure::Kernel(KernelFailure::InvalidProgram(actual))) if actual.message() == expected),
                            "name={name}, frozen={frozen}, window_first={window_first}, selected={:?}, expected={expected:?}, error={:?}, success={}",
                            selected.argument_types,
                            result.as_ref().err(),
                            result.is_ok(),
                        );
                    }
                }
            }
        }
        let public = crate::catalogue::build_builtin_engine_function_catalog().unwrap();
        let arguments = [DataType::Int64, DataType::Int64].map(|ty| FunctionArgument::Value {
            value_type: value_type(ty),
            constant: None,
        });
        let request = FunctionBindingRequest {
            arguments: &arguments,
            logical_argument_count: 2,
            expected_result_type: None,
        };
        let bound = public
            .resolve_bound_user(name, FunctionKind::Aggregate, request, &COMPILE)
            .unwrap();
        let profile = public
            .pure_overload_declaration_observed(
                &bound.function_id,
                FunctionKind::Aggregate,
                &bound.selected.overload,
                &COMPILE,
            )
            .unwrap();
        assert_eq!(
            profile.implementation().abi,
            PureKernelAbi::AggregateWindowV1
        );
        for lifecycle in [
            PureCallLifecycle::Aggregate,
            PureCallLifecycle::AggregateWindow {
                distinct: false,
                ordered: false,
            },
        ] {
            profile
                .admit_selected_lifecycle_observed(&bound.selected, 2, lifecycle, &COMPILE)
                .unwrap();
        }
    }
}
