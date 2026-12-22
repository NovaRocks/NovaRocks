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
    FunctionOverloadId,
};
use crate::{FunctionKind, FunctionResultType, FunctionValueType};
use arrow_schema::DataType;
use novarocks_scalar_types::{
    ArgumentControl, CallEffects, CallProofScope, CompileCheckpoints, CompileControlError,
    DecimalOverflowPolicy, ExpressionUseId, FunctionEffectDeclaration, FunctionFailureBehavior,
    FunctionInstanceState, FunctionIntrinsicRowError, FunctionNullBehavior, FunctionVolatility,
    ObservableEffects, SemanticParameters,
};
use std::sync::atomic::{AtomicUsize, Ordering};
struct CompileControl(Option<CompileControlError>);
impl PureCompileControl for CompileControl {
    fn checkpoint(&self, _: CompilePhase, _: u32) -> Result<(), CompileControlError> {
        self.0.clone().map_or(Ok(()), Err)
    }
}
#[derive(Debug, Default)]
struct Counts {
    refine: AtomicUsize,
    prepare: AtomicUsize,
    begin: AtomicUsize,
}
struct Fixture {
    counts: Arc<Counts>,
    foreign_contract: bool,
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
            counts: Arc::new(Counts::default()),
            foreign_contract: false,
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
        self.counts.refine.fetch_add(1, Ordering::Relaxed);
        self.validate_selected(input.selected, input.request, control)?;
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

impl FunctionBindingResolver for Fixture {
    fn resolve(
        &self,
        _: FunctionBindingRequest<'_>,
        _control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<FunctionBindingSelection, FunctionBindingError> {
        panic!("must not reselect")
    }
    fn validate_selected(
        &self,
        selected: &FunctionBindingSelection,
        request: FunctionBindingRequest<'_>,
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<(), FunctionBindingError> {
        if !std::ptr::eq(selected, self.selected.as_ref())
            || !crate::binding::arguments_equal_for_test(
                request.arguments,
                &self.arguments,
                control,
            )?
            || request.logical_argument_count != self.arguments.len()
        {
            return Err(FunctionBindingError::UnknownFunction);
        }
        Ok(())
    }
}
impl Fixture {
    fn frozen(&self) -> CallEffects {
        CallEffects {
            value_stability: self.declaration.value_stability,
            own_row_error: self.declaration.own_row_error,
            failure_behavior: self.declaration.failure_behavior,
            null_behavior: self.declaration.null_behavior.clone(),
            argument_control: self.declaration.argument_control,
            instance_state: self.declaration.instance_state,
            observable_effects: self.declaration.observable_effects,
            environment: Box::new([]),
            proof_scope: CallProofScope::Unconditional,
        }
    }
}
impl PureTableImplementation for Fixture {
    fn prepare_table(
        &self,
        input: CallEffectInput<'_>,
        contract: Arc<TableCallContract>,
        control: &dyn PureCompileControl,
    ) -> Result<Arc<dyn PreparedTableKernel>, KernelFailure> {
        self.counts.prepare.fetch_add(1, Ordering::Relaxed);
        assert!(std::ptr::eq(contract.call().selected(), input.selected));
        control
            .checkpoint(CompilePhase::FunctionSpecialization, 0)
            .map_err(crate::kernel_control::compile_failure)?;
        let contract = if self.foreign_contract {
            Arc::new((*contract).clone())
        } else {
            contract
        };
        Ok(Arc::new(Kernel {
            contract,
            counts: self.counts.clone(),
        }))
    }
}
#[derive(Debug)]
struct Kernel {
    contract: Arc<TableCallContract>,
    counts: Arc<Counts>,
}
impl PreparedTableKernel for Kernel {
    fn contract(&self) -> &Arc<TableCallContract> {
        &self.contract
    }
    fn expansion_lengths(
        &self,
        _: &[ArrayRef],
        _: &dyn KernelEvaluationControl,
    ) -> Result<Vec<usize>, KernelFailure> {
        self.counts.begin.fetch_add(1, Ordering::Relaxed);
        panic!("preparation must not start an expansion")
    }
    fn expand(
        &self,
        _: &[ArrayRef],
        _: &[ExpansionRange],
        _: &dyn KernelEvaluationControl,
    ) -> Result<Box<[ArrayRef]>, KernelFailure> {
        panic!("preparation must not expand any rows")
    }
}
fn fixture() -> Fixture {
    Fixture::new(&[i64_type(false)], &[i64_type(false)])
}
#[test]
fn fresh_frozen_owner_refines_prepares_once_without_expansion_and_rejects_forged_identity() {
    let owner = fixture();
    let input = owner.input();
    let mut previous = None;
    for frozen in [false, true] {
        owner.counts.refine.store(0, Ordering::Relaxed);
        owner.counts.prepare.store(0, Ordering::Relaxed);
        let arguments = ScopedRelationalEffects::pure_value(input.context.relation().unwrap());
        let prepared = if frozen {
            specialize_frozen_table(
                &owner,
                input,
                owner.selected.clone(),
                &owner.frozen(),
                arguments,
                &CompileControl(None),
            )
        } else {
            specialize_table(
                &owner,
                input,
                owner.selected.clone(),
                arguments,
                &CompileControl(None),
            )
        }
        .unwrap();
        assert_eq!(owner.counts.refine.load(Ordering::Relaxed), 1);
        assert_eq!(owner.counts.prepare.load(Ordering::Relaxed), 1);
        assert_eq!(owner.counts.begin.load(Ordering::Relaxed), 0);
        assert!(std::ptr::eq(
            prepared.prepared().contract().call().selected(),
            owner.selected.as_ref()
        ));
        let effects = prepared
            .effects()
            .for_use(input.context.relation().unwrap())
            .unwrap();
        if let Some(previous) = previous {
            assert_eq!(previous, effects);
        }
        previous = Some(effects);
        assert!(effects.has_instance_state);
    }
    owner.counts.prepare.store(0, Ordering::Relaxed);
    let mut frozen = owner.frozen();
    frozen.observable_effects.warnings = true;
    assert!(matches!(
        specialize_frozen_table(
            &owner,
            input,
            owner.selected.clone(),
            &frozen,
            ScopedRelationalEffects::pure_value(input.context.relation().unwrap()),
            &CompileControl(None)
        ),
        Err(FunctionSpecializationFailure::InvalidInput(_))
    ));
    let mut context = input.context.relation().unwrap();
    context.identity.call = novarocks_scalar_types::RelationCallId::new(99);
    assert!(matches!(
        specialize_table(
            &owner,
            input,
            owner.selected.clone(),
            ScopedRelationalEffects::pure_value(context),
            &CompileControl(None)
        ),
        Err(FunctionSpecializationFailure::Effects(_))
    ));
    assert_eq!(owner.counts.prepare.load(Ordering::Relaxed), 0);
    let mut owner = fixture();
    owner.foreign_contract = true;
    let input = owner.input();
    assert!(matches!(
        specialize_table(
            &owner,
            input,
            owner.selected.clone(),
            ScopedRelationalEffects::pure_value(input.context.relation().unwrap()),
            &CompileControl(None)
        ),
        Err(FunctionSpecializationFailure::Kernel(
            KernelFailure::Internal(_)
        ))
    ));
    assert_eq!(owner.counts.begin.load(Ordering::Relaxed), 0);
}

#[test]
fn compile_entry_errors_remain_typed_before_owner_refinement_or_preparation() {
    for failure in [
        CompileControlError::Cancelled,
        CompileControlError::DeadlineExceeded,
        CompileControlError::ResourceExhausted,
    ] {
        let owner = fixture();
        let input = owner.input();
        for frozen in [false, true] {
            let arguments = ScopedRelationalEffects::pure_value(input.context.relation().unwrap());
            let result = if frozen {
                specialize_frozen_table(
                    &owner,
                    input,
                    owner.selected.clone(),
                    &owner.frozen(),
                    arguments,
                    &CompileControl(Some(failure.clone())),
                )
            } else {
                specialize_table(
                    &owner,
                    input,
                    owner.selected.clone(),
                    arguments,
                    &CompileControl(Some(failure.clone())),
                )
            };
            assert!(
                matches!(result,Err(FunctionSpecializationFailure::Control(actual)) if actual==failure)
            );
            assert_eq!(owner.counts.refine.load(Ordering::Relaxed), 0);
            assert_eq!(owner.counts.prepare.load(Ordering::Relaxed), 0);
            assert_eq!(owner.counts.begin.load(Ordering::Relaxed), 0);
        }
    }
}
