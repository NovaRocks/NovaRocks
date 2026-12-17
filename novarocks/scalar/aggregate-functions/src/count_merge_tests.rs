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
use novarocks_scalar_types::{
    EvaluationDemand, EvaluationRegionId, ExpressionEffectContext, ExpressionUseId,
};
use std::sync::{Arc, Mutex};

#[derive(Default)]
struct Control {
    trace: Mutex<Vec<(CompilePhase, u32)>>,
    refusal: Option<(usize, CompileControlError)>,
}
impl PureCompileControl for Control {
    fn checkpoint(&self, phase: CompilePhase, units: u32) -> Result<(), CompileControlError> {
        assert_eq!(phase, CompilePhase::FunctionSpecialization);
        assert!(units <= 256);
        let mut trace = self.trace.lock().unwrap();
        let ordinal = trace.len();
        if let Some((stop, _)) = self.refusal {
            assert!(ordinal <= stop, "callback after the original refusal");
        }
        trace.push((phase, units));
        match self.refusal.clone() {
            Some((stop, cause)) if stop == ordinal => Err(cause),
            _ => Ok(()),
        }
    }
}
fn operator() -> novarocks_scalar_types::RelationEffectContext {
    novarocks_scalar_types::RelationEffectContext::call(
        novarocks_scalar_types::RelationCallId::new(0),
    )
}
fn state_context() -> ExpressionEffectContext {
    ExpressionEffectContext {
        use_id: ExpressionUseId::new(u32::MAX),
        region: EvaluationRegionId::new(0),
        demand: EvaluationDemand::Value,
    }
}
fn ty(nullable: bool) -> FunctionValueType {
    FunctionValueType::new(DataType::Int64, nullable)
}
fn causes() -> [CompileControlError; 3] {
    [
        CompileControlError::Cancelled,
        CompileControlError::DeadlineExceeded,
        CompileControlError::ResourceExhausted,
    ]
}

/// A refiner-only fixture proves the public demand grammar for logical arities
/// that have no installed builtin aggregate in this test. It is not a kernel.
struct CountFixture {
    catalog: PureEngineFunctionCatalog,
    id: FunctionId,
    args: Vec<FunctionArgument>,
    selected: Arc<FunctionBindingSelection>,
    parameters: SemanticParameters,
    state: FunctionValueType,
}
impl CountFixture {
    fn new(logical: usize) -> Self {
        let original = crate::catalogue::build_builtin_engine_function_catalog().unwrap();
        let mut builder = EngineFunctionCatalogBuilder::new();
        builder
            .register(
                original
                    .definition("count", FunctionKind::Aggregate)
                    .unwrap()
                    .clone(),
            )
            .unwrap();
        let catalog = builder
            .seal_pure([InstalledPureKernel {
                function: FunctionId::try_new("builtin.aggregate/count/v1").unwrap(),
                kind: FunctionKind::Aggregate,
                implementation: PureImplementationDeclaration {
                    overload: FunctionOverloadId::try_new(
                        "builtin.aggregate/count/()->i64 | (any)->i64",
                    )
                    .unwrap(),
                    implementation: PureImplementationId::try_new(
                        "builtin.aggregate/count/selected-v1",
                    )
                    .unwrap(),
                    abi: PureKernelAbi::AggregateWindowV1,
                },
                aggregate_state_format: Some(
                    AggregateStateFormatIdentity::try_new("novarocks/count/state-v1").unwrap(),
                ),
            }])
            .unwrap();
        let args: Vec<_> = (0..logical)
            .map(|_| FunctionArgument::Value {
                value_type: FunctionValueType::new(DataType::Int32, true),
                constant: None,
            })
            .collect();
        let bound = catalog
            .metadata()
            .resolve_bound_user(
                "count",
                FunctionKind::Aggregate,
                FunctionBindingRequest {
                    arguments: &args,
                    logical_argument_count: logical,
                    expected_result_type: None,
                },
                &Control::default(),
            )
            .unwrap();
        Self {
            catalog,
            args,
            id: bound.function_id,
            selected: Arc::new(bound.selected),
            parameters: SemanticParameters::try_new([]).unwrap(),
            state: ty(true),
        }
    }
    fn input(&self, phase: AggregateKernelPhase) -> CallEffectInput<'_> {
        CallEffectInput {
            context: (operator()).into(),
            argument_uses: CallArgumentUses::AggregateMerge {
                phase,
                state_context: (state_context()).into(),
                state_input_type: &self.state,
            },
            function_id: &self.id,
            kind: FunctionKind::Aggregate,
            selected: self.selected.as_ref(),
            request: FunctionBindingRequest {
                arguments: &self.args,
                logical_argument_count: self.args.len(),
                expected_result_type: None,
            },
            environment: &[],
            parameters: &self.parameters,
            decimal_overflow_policy: DecimalOverflowPolicy::OutputNull,
            proof_scope: CallProofScope::Relation(operator().identity),
        }
    }
    fn options(&self, phase: AggregateKernelPhase) -> PureCallPreparation {
        PureCallPreparation::Aggregate {
            arguments: ScopedRelationalEffects::pure_value(operator()),
            options: AggregatePreparationOptions {
                state_interpretation: None,
                phase,
                distinct: false,
                order_keys: Arc::from([]),
                state_input_type: Some(self.state.clone()),
            },
        }
    }
    fn prepare(
        &self,
        phase: AggregateKernelPhase,
        control: &dyn PureCompileControl,
    ) -> Result<PureCallSpecialization, FunctionSpecializationFailure> {
        self.catalog.prepare_fresh(
            self.input(phase),
            Arc::clone(&self.selected),
            self.options(phase),
            control,
        )
    }
}

#[test]
fn installed_count_merge_fresh_and_frozen_keep_static_signature_and_actual_state() {
    for logical in [0, 1] {
        let fixture = CountFixture::new(logical);
        for phase in [
            AggregateKernelPhase::Intermediate,
            AggregateKernelPhase::Final,
        ] {
            let fresh = fixture.prepare(phase, &Control::default()).unwrap();
            let PreparedPureKernel::Aggregate(handle) = fresh.prepared() else {
                panic!("installed aggregate handle");
            };
            assert_eq!(handle.contract().phase(), phase);
            assert_eq!(handle.contract().call().logical_argument_count(), logical);
            assert_eq!(handle.contract().state_input_type(), Some(&fixture.state));
            assert!(std::ptr::eq(
                handle.contract().call().selected(),
                fixture.selected.as_ref()
            ));
            if logical == 1 {
                assert!(
                    matches!(handle.contract().call().selected().argument_types[0], FunctionArgumentType::Value(ref actual) if actual.data_type() == &DataType::Int32 && actual.nullable())
                );
            }
            let frozen = fixture
                .catalog
                .prepare_frozen(
                    fixture.input(phase),
                    Arc::clone(&fixture.selected),
                    handle.contract().call().effects(),
                    fixture.options(phase),
                    &Control::default(),
                )
                .unwrap();
            assert_eq!(frozen.implementation(), fresh.implementation());
            assert_eq!(
                frozen.call_contract().effects(),
                fresh.call_contract().effects()
            );
        }
    }
}

#[test]
fn installed_merge_options_cannot_replace_phase_or_full_actual_state_type() {
    let fixture = CountFixture::new(0);
    for (phase, state) in [
        (AggregateKernelPhase::Single, Some(fixture.state.clone())),
        (
            AggregateKernelPhase::Intermediate,
            Some(fixture.state.clone()),
        ),
        (AggregateKernelPhase::Final, None),
        (AggregateKernelPhase::Final, Some(ty(false))),
        (
            AggregateKernelPhase::Final,
            Some(FunctionValueType::new(DataType::UInt64, true)),
        ),
    ] {
        let options = PureCallPreparation::Aggregate {
            arguments: ScopedRelationalEffects::pure_value(operator()),
            options: AggregatePreparationOptions {
                state_interpretation: None,
                phase,
                distinct: false,
                order_keys: Arc::from([]),
                state_input_type: state,
            },
        };
        assert!(matches!(
            fixture.catalog.prepare_fresh(
                fixture.input(AggregateKernelPhase::Final),
                Arc::clone(&fixture.selected),
                options,
                &Control::default()
            ),
            Err(FunctionSpecializationFailure::Kernel(
                KernelFailure::InvalidProgram(_)
            ))
        ));
    }
    let invalid_options: [(bool, Arc<[AggregateOrderKey]>); 2] = [
        (true, Arc::from([])),
        (
            false,
            Arc::from([AggregateOrderKey {
                ascending: true,
                nulls_first: true,
            }]),
        ),
    ];
    for (distinct, order_keys) in invalid_options {
        let options = PureCallPreparation::Aggregate {
            arguments: ScopedRelationalEffects::pure_value(operator()),
            options: AggregatePreparationOptions {
                state_interpretation: None,
                phase: AggregateKernelPhase::Final,
                distinct,
                order_keys,
                state_input_type: Some(fixture.state.clone()),
            },
        };
        assert!(
            fixture
                .catalog
                .prepare_fresh(
                    fixture.input(AggregateKernelPhase::Final),
                    Arc::clone(&fixture.selected),
                    options,
                    &Control::default()
                )
                .is_err()
        );
    }
}

#[test]
fn installed_count_preserves_each_control_prefix() {
    let control_causes = causes();
    let fixture = CountFixture::new(0);
    let baseline = Control::default();
    fixture
        .prepare(AggregateKernelPhase::Final, &baseline)
        .unwrap();
    let expected = baseline.trace.lock().unwrap().clone();
    for stop in 0..expected.len() {
        for cause in control_causes.iter().cloned() {
            let control = Control {
                refusal: Some((stop, cause.clone())),
                ..Control::default()
            };
            let result = fixture.prepare(AggregateKernelPhase::Final, &control);
            let actual = match result {
                Err(FunctionSpecializationFailure::Control(actual)) => Some(actual),
                Err(FunctionSpecializationFailure::Kernel(KernelFailure::Cancelled)) => {
                    Some(CompileControlError::Cancelled)
                }
                Err(FunctionSpecializationFailure::Kernel(KernelFailure::DeadlineExceeded)) => {
                    Some(CompileControlError::DeadlineExceeded)
                }
                Err(FunctionSpecializationFailure::Kernel(KernelFailure::ResourceExhausted)) => {
                    Some(CompileControlError::ResourceExhausted)
                }
                _ => None,
            };
            assert_eq!(actual, Some(cause));
            assert_eq!(*control.trace.lock().unwrap(), expected[..=stop]);
        }
    }
}
