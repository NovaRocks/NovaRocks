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

use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use arrow_array::{Array, ArrayRef, Int32Array};
use arrow_schema::DataType;
use novarocks_functions::testkit::scalar::{
    ArgumentKind, ArgumentLayout, CheckFailure, ExpectedRow, ScalarCase, ScalarReport, check_scalar,
};
use novarocks_functions::testkit::{CallBinding, CallCase, CompileRecorder};
use novarocks_functions::{
    AggregateStateAllocator, ConstantValidation, ConstantValue, DataFailureReason,
    EvaluatedArgument, FunctionArgument, FunctionVisibility, KernelDiagnostic,
    KernelEvaluationControl, KernelFailure, MAX_UNOBSERVED_KERNEL_WORK, PureEngineFunctionCatalog,
    PureImplementationId, RowDataError, ScalarCallInput, SelectedValues,
    authoring::{
        BatchAlgorithm, ScalarFunctionFacts, ScalarOverload, ScalarPartialDefinition, Signature,
        TypeSpec, batch,
    },
    testkit::installed_functions,
};
use novarocks_scalar_types::{
    ArgumentControl, CompilePhase, FunctionEffectDeclaration, FunctionFailureBehavior,
    FunctionInstanceState, FunctionIntrinsicRowError, FunctionNullBehavior, FunctionValueType,
    FunctionVolatility, ObservableEffects,
};

const NAME: &str = "scalar_testkit_fixture";
pub(super) const BODY_WORK: u32 = 17;
pub(super) const WAIT: Duration = Duration::from_millis(7);
pub(super) const ROW_ERROR: &str = "synthetic row error";

#[derive(Clone, Copy, Debug)]
pub(super) enum Kernel {
    Correct,
    OriginalRowOnCompact,
    OriginalRowErrorOrdinal,
    OriginalRowOnScalar,
    CallbackAfterRefusal,
    SwallowRefusal,
    OverWorkLimit,
    Wait,
    ReserveDefaultHost,
}

#[derive(Clone, Copy)]
pub(super) enum Effects {
    Ordinary,
    RefineVolatility,
    Rng,
    Wait,
    State,
    Warnings,
}

#[derive(Debug, Default)]
pub(super) struct Observations {
    pub(super) invocations: Mutex<Vec<Invocation>>,
    pub(super) ignored_refusals: AtomicUsize,
    pub(super) hosts: Mutex<Vec<HostReservation>>,
}

/// Keep the test's first reservation live during all later instantiations.
pub(super) struct HostReservation {
    pub(super) allocator: Arc<dyn AggregateStateAllocator>,
    bytes: usize,
}

impl std::fmt::Debug for HostReservation {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HostReservation")
            .field("bytes", &self.bytes)
            .finish_non_exhaustive()
    }
}

impl Drop for HostReservation {
    fn drop(&mut self) {
        self.allocator
            .opaque_allocation_host()
            .expect("original reservation host")
            .release_opaque(self.bytes);
    }
}

#[derive(Debug, Eq, PartialEq)]
pub(super) struct Invocation {
    pub(super) rows: Vec<usize>,
    pub(super) arguments: Vec<ArgumentLayout>,
}

pub(super) struct Fixture {
    catalogue: PureEngineFunctionCatalog,
    pub(super) seen: Arc<Observations>,
}

impl Fixture {
    pub(super) fn new(kernel: Kernel, effects: Effects) -> Self {
        let seen = Arc::new(Observations::default());
        let declaration = FunctionEffectDeclaration {
            value_stability: match effects {
                Effects::RefineVolatility => FunctionVolatility::Volatile,
                _ => FunctionVolatility::Immutable,
            },
            own_row_error: if matches!(kernel, Kernel::OriginalRowErrorOrdinal) {
                FunctionIntrinsicRowError::MayRaise
            } else {
                FunctionIntrinsicRowError::NoRowError
            },
            failure_behavior: FunctionFailureBehavior::Propagate,
            null_behavior: FunctionNullBehavior::CalledOnNull,
            argument_control: ArgumentControl::Eager,
            instance_state: if matches!(effects, Effects::State) {
                FunctionInstanceState::ScalarInstance
            } else {
                FunctionInstanceState::None
            },
            observable_effects: ObservableEffects {
                rng_sampling: matches!(effects, Effects::Rng),
                warnings: matches!(effects, Effects::Warnings),
                controlled_wait: matches!(effects, Effects::Wait),
            },
            environment_dependencies: Box::default(),
        };
        let observations = Arc::clone(&seen);
        let catalogue = installed_functions(|builder| {
            builder.register_partial_scalar(
                "testkit",
                ScalarPartialDefinition {
                    facts: ScalarFunctionFacts {
                        name: NAME,
                        visibility: FunctionVisibility::Public,
                        description: "",
                    },
                    overloads: vec![ScalarOverload {
                        signature: Signature::new(
                            vec![TypeSpec::Int32, TypeSpec::Int32],
                            TypeSpec::Int32,
                        ),
                        implementation: batch(move |_, _, _, _| {
                            Ok(Body {
                                kernel,
                                seen: observations.clone(),
                            })
                        }),
                        implementation_id: PureImplementationId::try_new(
                            "fixture/scalar-testkit/body-v1",
                        )
                        .unwrap(),
                        support_version: "fixture-v1",
                        effects: declaration,
                        result_type: None,
                        static_row_error: None,
                        dependencies: vec![],
                        may_raise_invocation_data: false,
                        refine_effects: if matches!(effects, Effects::RefineVolatility) {
                            Some(|input, mut base, work| {
                                work.step()?;
                                if let FunctionArgument::Value {
                                    constant: Some(constant),
                                    ..
                                } = &input.request.arguments[1]
                                    && int32(constant.pool().array())
                                        .value(constant.ordinal() as usize)
                                        == 1
                                {
                                    base.value_stability = FunctionVolatility::Stable;
                                }
                                Ok(base)
                            })
                        } else {
                            None
                        },
                    }],
                },
            )
        });
        Self { catalogue, seen }
    }

    pub(super) fn ordinary(&self, name: &str) -> Result<ScalarReport, CheckFailure> {
        self.check(
            name,
            [Some(2), Some(3), Some(7), Some(11)],
            None,
            &[const { ExpectedRow::Value }; 4],
            Some([Some(19), Some(22), Some(30), Some(40)]),
        )
    }

    pub(super) fn check(
        &self,
        name: &str,
        left: [Option<i32>; 4],
        right_constant: Option<i32>,
        expected: &[ExpectedRow<'_>; 4],
        values: Option<[Option<i32>; 4]>,
    ) -> Result<ScalarReport, CheckFailure> {
        let ty = integer();
        let constant = right_constant.map(|value| {
            ConstantValue::from_i32(
                Arc::new(ty.try_to_field("right").unwrap()),
                ty.clone(),
                value,
                ConstantValidation::INPUT_DERIVED,
                CompilePhase::Validate,
                &CompileRecorder::new(None),
            )
            .unwrap()
        });
        let binding_arguments = [
            FunctionArgument::Value {
                value_type: ty.clone(),
                constant: None,
            },
            FunctionArgument::Value {
                value_type: ty.clone(),
                constant: constant.clone(),
            },
        ];
        let call = CallCase::scalar(
            name,
            &self.catalogue,
            CallBinding::User(NAME),
            &binding_arguments,
        );
        let left: ArrayRef = Arc::new(Int32Array::from(left.to_vec()));
        let right: ArrayRef = Arc::new(Int32Array::from(vec![17, 19, 23, 29]));
        let evaluated = [
            EvaluatedArgument::Column(&left),
            constant.as_ref().map_or(
                EvaluatedArgument::Column(&right),
                EvaluatedArgument::Constant,
            ),
        ];
        let values =
            values.map(|values| -> ArrayRef { Arc::new(Int32Array::from(values.to_vec())) });
        check_scalar(&ScalarCase::new(
            call,
            left.len(),
            &evaluated,
            &ty,
            values.as_ref(),
            expected,
        ))
    }
}

fn integer() -> FunctionValueType {
    FunctionValueType::new(DataType::Int32, true)
}

struct Body {
    kernel: Kernel,
    seen: Arc<Observations>,
}

impl Body {
    fn observe_control(&self, control: &dyn KernelEvaluationControl) -> Result<(), KernelFailure> {
        match self.kernel {
            Kernel::Wait => control.wait(WAIT),
            Kernel::OverWorkLimit => control.checkpoint(MAX_UNOBSERVED_KERNEL_WORK + 1),
            Kernel::CallbackAfterRefusal => {
                let result = control.checkpoint(BODY_WORK);
                if result.is_err() {
                    let _ = control.checkpoint(BODY_WORK + 1);
                }
                result
            }
            Kernel::SwallowRefusal => {
                if control.checkpoint(BODY_WORK).is_err() {
                    self.seen.ignored_refusals.fetch_add(1, Ordering::Relaxed);
                }
                Ok(())
            }
            _ => control.checkpoint(BODY_WORK),
        }
    }

    fn left_value(
        &self,
        argument: EvaluatedArgument<'_>,
        ordinal: usize,
        row: usize,
    ) -> Option<i32> {
        let array = int32(argument.array());
        match (self.kernel, argument) {
            (Kernel::OriginalRowOnCompact, EvaluatedArgument::SelectedColumn(_)) => {
                Some(array.value(row))
            }
            (Kernel::OriginalRowOnScalar, EvaluatedArgument::Scalar(_)) => {
                array.iter().nth(row).flatten()
            }
            _ => value(argument, ordinal, row),
        }
    }
}

impl BatchAlgorithm for Body {
    type State = ();
    fn supports_broadcast(&self, ordinal: usize) -> bool {
        ordinal == 0
    }

    fn initialize(
        &self,
        allocator: Option<Arc<dyn AggregateStateAllocator>>,
    ) -> Result<(), KernelFailure> {
        if matches!(self.kernel, Kernel::ReserveDefaultHost) {
            let missing = || {
                KernelFailure::InvalidProgram(KernelDiagnostic::new(
                    "the fixture requires an opaque allocation host",
                ))
            };
            let allocator = allocator.ok_or_else(missing)?;
            let opaque = allocator.opaque_allocation_host().ok_or_else(missing)?;
            let mut hosts = self.seen.hosts.lock().unwrap();
            // Allow room for the adapter's real inline charge. Two such
            // live reservations still cannot fit on the same ledger.
            let bytes = usize::MAX / 2 + 1;
            opaque.reserve_opaque(bytes)?;
            hosts.push(HostReservation { allocator, bytes });
        }
        Ok(())
    }

    fn evaluate<'a>(
        &self,
        _: &mut (),
        input: ScalarCallInput<'_, 'a>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<SelectedValues<'a>, KernelFailure> {
        let [left, right] = input.arguments() else {
            panic!("the fixture consumes two exact arguments");
        };
        self.seen.invocations.lock().unwrap().push(Invocation {
            rows: input.selection().iter().collect(),
            arguments: input.arguments().iter().map(layout).collect(),
        });
        self.observe_control(control)?;

        let mut errors = Vec::new();
        let output =
            Int32Array::from_iter(input.selection().iter().enumerate().map(|(ordinal, row)| {
                let left = self.left_value(*left, ordinal, row)?;
                if matches!(self.kernel, Kernel::OriginalRowErrorOrdinal) && left == 13 {
                    errors.push(RowDataError::with_static_reason(
                        row,
                        DataFailureReason::InvalidValue,
                        ROW_ERROR,
                    ));
                    return None;
                }
                Some(left + value(*right, ordinal, row)?)
            }));
        SelectedValues::try_new(
            input.selection(),
            input.contract().result_type().data_type(),
            Arc::new(output),
            errors.into_boxed_slice(),
        )
        .map_err(KernelFailure::from)
    }
}

fn int32(array: &ArrayRef) -> &Int32Array {
    array.as_any().downcast_ref::<Int32Array>().unwrap()
}

fn value(argument: EvaluatedArgument<'_>, ordinal: usize, row: usize) -> Option<i32> {
    let array = int32(argument.array());
    let index = argument.value_row(ordinal, row);
    (!array.is_null(index)).then(|| array.value(index))
}

fn layout(argument: &EvaluatedArgument<'_>) -> ArgumentLayout {
    let kind = match argument {
        EvaluatedArgument::Column(_) => ArgumentKind::Column,
        EvaluatedArgument::SelectedColumn(_) => ArgumentKind::SelectedColumn,
        EvaluatedArgument::Scalar(_) => ArgumentKind::Scalar,
        EvaluatedArgument::Constant(_) => ArgumentKind::Constant,
        EvaluatedArgument::ConstantView(_) => ArgumentKind::ConstantView,
    };
    ArgumentLayout {
        kind,
        rows: argument.array().len(),
    }
}
