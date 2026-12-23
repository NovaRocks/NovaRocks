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

use super::*;
use crate::{
    CallEffectInput, FunctionArgument, FunctionBindingError, FunctionBindingRequest,
    FunctionBindingSelection, FunctionEffectOwner, FunctionEffectOwnerError, FunctionId,
    FunctionOverloadId, refine_call_effects,
};
use arrow_array::{FixedSizeBinaryArray, Int32Array, Int64Array, StringArray};
use arrow_schema::DataType;
use novarocks_scalar_types::{
    CallEffects, CallProofScope, CompileControlError, DecimalOverflowPolicy, ExpressionUseId,
    FunctionEffectDeclaration, FunctionFailureBehavior, FunctionInstanceState,
    FunctionIntrinsicRowError, FunctionNullBehavior, FunctionVolatility, ObservableEffects,
    SemanticParameters, ValueLogicalType,
};
use std::{sync::Mutex, time::Duration};

struct CompileControl(Option<CompileControlError>);
impl PureCompileControl for CompileControl {
    fn checkpoint(&self, _: CompilePhase, _: u32) -> Result<(), CompileControlError> {
        self.0.clone().map_or(Ok(()), Err)
    }
}
struct RuntimeControl {
    failure: Option<KernelFailure>,
    positive_only: bool,
    work: Mutex<Vec<u32>>,
}
impl RuntimeControl {
    fn normal() -> Self {
        Self {
            failure: None,
            positive_only: false,
            work: Mutex::default(),
        }
    }
    fn fail(failure: KernelFailure, positive_only: bool) -> Self {
        Self {
            failure: Some(failure),
            positive_only,
            work: Mutex::default(),
        }
    }
    fn assert_quantum_failure(&self) {
        let work = self.work.lock().unwrap();
        let (quantum, entries) = work.split_last().expect("observed control failure");
        assert_eq!(*quantum, crate::MAX_UNOBSERVED_KERNEL_WORK);
        assert!(!entries.is_empty());
        assert!(entries.iter().all(|units| *units == 0));
    }
}
impl KernelEvaluationControl for RuntimeControl {
    fn checkpoint(&self, units: u32) -> Result<(), KernelFailure> {
        assert!(units <= crate::MAX_UNOBSERVED_KERNEL_WORK);
        self.work.lock().unwrap().push(units);
        if (!self.positive_only || units > 0)
            && let Some(failure) = &self.failure
        {
            Err(failure.clone())
        } else {
            Ok(())
        }
    }
    fn wait(&self, _: Duration) -> Result<(), KernelFailure> {
        panic!("table input validation must not wait")
    }
}

struct Fixture {
    id: FunctionId,
    selected: Arc<FunctionBindingSelection>,
    arguments: Vec<FunctionArgument>,
    uses: Vec<Option<ExpressionUseId>>,
    declaration: FunctionEffectDeclaration,
    parameters: SemanticParameters,
}
impl Fixture {
    fn new(arguments: &[FunctionValueType], results: &[FunctionValueType]) -> Self {
        let arguments = arguments
            .iter()
            .cloned()
            .map(|value_type| FunctionArgument::Value {
                value_type,
                constant: None,
            })
            .collect::<Vec<_>>();
        Self {
            id: FunctionId::try_new("fixture/table/exact-owner").unwrap(),
            selected: Arc::new(FunctionBindingSelection {
                overload: FunctionOverloadId::try_new("fixture/table/exact-relation").unwrap(),
                argument_types: novarocks_scalar_types::FunctionArgumentTypes::from_pure_boxed(
                    arguments
                        .iter()
                        .map(FunctionArgument::argument_type)
                        .collect::<Box<[_]>>(),
                ),
                result_type: FunctionResultType::Relation(
                    novarocks_scalar_types::FunctionParameterTypes::from_pure_boxed(
                        results.to_vec().into_boxed_slice(),
                    ),
                ),
                aggregate: None,
            }),
            uses: (0..arguments.len())
                .map(|ordinal| Some(ExpressionUseId::new(ordinal as u32 + 1)))
                .collect(),
            arguments,
            declaration: FunctionEffectDeclaration {
                value_stability: FunctionVolatility::Immutable,
                own_row_error: FunctionIntrinsicRowError::NoRowError,
                failure_behavior: FunctionFailureBehavior::Propagate,
                null_behavior: FunctionNullBehavior::CalledOnNull,
                argument_control: ArgumentControl::Table,
                instance_state: FunctionInstanceState::TableInstance,
                observable_effects: ObservableEffects::NONE,
                environment_dependencies: Box::new([]),
            },
            parameters: SemanticParameters::default(),
        }
    }
    fn input(&self) -> CallEffectInput<'_> {
        CallEffectInput {
            context: (novarocks_scalar_types::RelationEffectContext::call(
                novarocks_scalar_types::RelationCallId::new(0),
            ))
            .into(),
            argument_uses: crate::CallArgumentUses::SelectedChannels(&self.uses),
            function_id: &self.id,
            kind: FunctionKind::Table,
            selected: self.selected.as_ref(),
            request: FunctionBindingRequest {
                expected_result_type: None,
                arguments: &self.arguments,
                logical_argument_count: self.arguments.len(),
            },
            environment: &[],
            parameters: &self.parameters,
            decimal_overflow_policy: DecimalOverflowPolicy::ReportError,
            proof_scope: CallProofScope::Unconditional,
        }
    }
    fn call(&self) -> Arc<FunctionCallContract> {
        let input = self.input();
        let receipt = refine_call_effects(self, input, &CompileControl(None)).unwrap();
        Arc::new(
            FunctionCallContract::from_refined(
                input,
                &receipt,
                self.selected.clone(),
                &CompileControl(None),
            )
            .unwrap(),
        )
    }
    fn contract(&self) -> TableCallContract {
        TableCallContract::try_new(self.call(), &CompileControl(None)).unwrap()
    }
}
impl FunctionEffectOwner for Fixture {
    type Error = FunctionBindingError;
    fn declaration(
        &self,
        id: &FunctionId,
        selected: &FunctionBindingSelection,
    ) -> Result<&FunctionEffectDeclaration, Self::Error> {
        if id != &self.id || selected != self.selected.as_ref() {
            return Err(FunctionBindingError::UnknownFunction);
        }
        Ok(&self.declaration)
    }
    fn validate_and_refine(
        &self,
        input: CallEffectInput<'_>,
        control: &dyn PureCompileControl,
    ) -> Result<CallEffects, FunctionEffectOwnerError<Self::Error>> {
        let mut work = CompileCheckpoints::try_new(control, CompilePhase::FunctionSpecialization)
            .map_err(FunctionEffectOwnerError::Control)?;
        if input.function_id != &self.id
            || input.kind != FunctionKind::Table
            || input.selected != self.selected.as_ref()
            || input.request.logical_argument_count != self.arguments.len()
            || input.request.arguments.len() != self.arguments.len()
            || !input.environment.is_empty()
        {
            return Err(FunctionBindingError::InvalidBinding(
                "fixture exact table call differs".into(),
            )
            .into());
        }
        for (argument, expected) in input.request.arguments.iter().zip(&self.arguments) {
            if !argument.equals_observed(expected, CompilePhase::FunctionSpecialization, control)? {
                return Err(FunctionBindingError::InvalidBinding(
                    "fixture exact table argument differs".into(),
                )
                .into());
            }
            work.step().map_err(FunctionEffectOwnerError::Control)?;
        }
        work.finish().map_err(FunctionEffectOwnerError::Control)?;
        Ok(CallEffects {
            value_stability: self.declaration.value_stability,
            own_row_error: self.declaration.own_row_error,
            failure_behavior: self.declaration.failure_behavior,
            null_behavior: self.declaration.null_behavior.clone(),
            argument_control: self.declaration.argument_control,
            instance_state: self.declaration.instance_state,
            observable_effects: self.declaration.observable_effects,
            environment: Box::new([]),
            proof_scope: input.proof_scope,
        })
    }
}
fn i64_type(nullable: bool) -> FunctionValueType {
    FunctionValueType::new(DataType::Int64, nullable)
}
fn invalid_input<T: std::fmt::Debug>(result: Result<T, KernelFailure>) {
    assert!(
        matches!(result, Err(ref cause) if crate::kernel_control::test_contract::input(cause)),
        "{result:?}"
    );
}
#[test]
fn exact_table_contract_and_input_preserve_selected_arguments_and_nullability() {
    let fixture = Fixture::new(
        &[
            i64_type(false),
            FunctionValueType::new(DataType::Utf8, true),
        ],
        &[i64_type(false)],
    );
    let call = fixture.call();
    let contract = TableCallContract::try_new(call.clone(), &CompileControl(None)).unwrap();
    assert!(Arc::ptr_eq(contract.call(), &call));
    assert!(std::ptr::eq(
        contract.call().selected(),
        fixture.selected.as_ref()
    ));
    assert_eq!(contract.call().kind(), FunctionKind::Table);
    assert_eq!(
        contract.call().effects().argument_control,
        ArgumentControl::Table
    );
    assert_eq!(
        contract.call().effects().instance_state,
        FunctionInstanceState::TableInstance
    );
    assert!(contract.call().selected().aggregate.is_none());
    let array: ArrayRef = Arc::new(Int64Array::from(vec![1, 4]));
    let nullable_string: ArrayRef = Arc::new(StringArray::from(vec![None, Some("x")]));
    let mut arguments = [array, nullable_string];
    let control = RuntimeControl::normal();
    validate_arguments(&contract, 2, &arguments, &control).unwrap();
    invalid_input(validate_arguments(&contract, 2, &arguments[..1], &control));
    arguments[0] = Arc::new(Int64Array::from(vec![None, Some(4)]));
    invalid_input(validate_arguments(&contract, 2, &arguments, &control));
    let nullable = Fixture::new(&[i64_type(true)], &[i64_type(false)]).contract();
    validate_arguments(&nullable, 2, &arguments[..1], &control).unwrap();
}

#[test]
fn input_rejects_wrong_type_or_length() {
    let contract = Fixture::new(&[i64_type(true)], &[i64_type(false)]).contract();
    let wrong_type: ArrayRef = Arc::new(Int32Array::from(vec![1; 2]));
    let short: ArrayRef = Arc::new(Int64Array::from(vec![1]));
    for argument in [wrong_type, short] {
        invalid_input(validate_arguments(
            &contract,
            2,
            &[argument],
            &RuntimeControl::normal(),
        ));
    }
}

#[test]
fn largeint_logical_domain_is_frozen_in_the_contract_not_guessed_from_binary16() {
    let largeint = FunctionValueType::try_with_logical_type(
        DataType::FixedSizeBinary(16),
        false,
        ValueLogicalType::LargeInt,
    )
    .unwrap();
    let physical = FunctionValueType::new(DataType::FixedSizeBinary(16), false);
    assert!(!largeint.same_value_domain(&physical));
    let logical = Fixture::new(
        std::slice::from_ref(&largeint),
        std::slice::from_ref(&largeint),
    )
    .contract();
    let raw = Fixture::new(
        std::slice::from_ref(&physical),
        std::slice::from_ref(&physical),
    )
    .contract();
    assert_ne!(logical, raw);
    assert_eq!(logical.argument_types().next(), Some(&largeint));
    assert_eq!(logical.result_types(), [largeint]);
    assert_eq!(raw.argument_types().next(), Some(&physical));
    let binary: ArrayRef =
        Arc::new(FixedSizeBinaryArray::try_from_iter((0..2).map(|_| [0u8; 16])).unwrap());
    let args = [binary];
    // The Arrow carrier deliberately cannot establish this root logical tag.
    validate_arguments(&logical, 2, &args, &RuntimeControl::normal()).unwrap();
    validate_arguments(&raw, 2, &args, &RuntimeControl::normal()).unwrap();
}

#[test]
fn empty_relation_binding_is_rejected_before_argument_validation() {
    let call = Fixture::new(&[], &[]).call();
    invalid_input(TableCallContract::try_new(call, &CompileControl(None)));
}

#[test]
fn outer_control_types_survive_preparation_and_input_validation() {
    let call = Fixture::new(&[i64_type(false)], &[i64_type(false)]).call();
    let contract = TableCallContract::try_new(call.clone(), &CompileControl(None)).unwrap();
    let array: ArrayRef = Arc::new(Int64Array::from(vec![1]));
    let arguments = [array];
    for (compile_failure, failure) in [
        (CompileControlError::Cancelled, KernelFailure::Cancelled),
        (
            CompileControlError::DeadlineExceeded,
            KernelFailure::DeadlineExceeded,
        ),
        (
            CompileControlError::ResourceExhausted,
            KernelFailure::ResourceExhausted,
        ),
    ] {
        assert_eq!(
            TableCallContract::try_new(
                call.clone(),
                &CompileControl(Some(compile_failure.clone()))
            )
            .unwrap_err(),
            KernelFailure::CompileControl(compile_failure)
        );
        let control = RuntimeControl::fail(failure.clone(), false);
        assert_eq!(
            validate_arguments(&contract, 1, &arguments, &control).unwrap_err(),
            failure
        );
    }
}

#[test]
fn more_than_one_quantum_of_input_rows_observes_control() {
    let arguments = [Arc::new(Int64Array::from(vec![1; 600])) as ArrayRef];
    let contract = Fixture::new(&[i64_type(false)], &[i64_type(false)]).contract();
    validate_arguments(&contract, 600, &arguments, &RuntimeControl::normal()).unwrap();
    for failure in [
        KernelFailure::Cancelled,
        KernelFailure::DeadlineExceeded,
        KernelFailure::ResourceExhausted,
    ] {
        let control = RuntimeControl::fail(failure.clone(), true);
        assert_eq!(
            validate_arguments(&contract, 600, &arguments, &control).unwrap_err(),
            failure
        );
        control.assert_quantum_failure();
    }
}
