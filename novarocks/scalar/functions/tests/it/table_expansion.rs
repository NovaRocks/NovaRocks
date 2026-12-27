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

use super::fixtures::RecipeControl;
use arrow_array::{ArrayRef, Int32Array, Int64Array};
use arrow_schema::DataType;
use novarocks_functions::*;
use novarocks_scalar_types::{
    ArgumentControl, CallEffects, CallProofScope, DecimalOverflowPolicy, ExpressionUseId,
    FunctionEffectDeclaration, FunctionFailureBehavior, FunctionInstanceState,
    FunctionIntrinsicRowError, FunctionNullBehavior, FunctionVolatility, ObservableEffects,
    PureCompileControl, RelationCallId, RelationEffectContext, SemanticParameters,
};
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

struct Owner(FunctionEffectDeclaration);
impl FunctionEffectOwner for Owner {
    type Error = FunctionBindingError;
    fn declaration(
        &self,
        _: &FunctionId,
        _: &FunctionBindingSelection,
    ) -> Result<&FunctionEffectDeclaration, Self::Error> {
        Ok(&self.0)
    }
    fn validate_and_refine(
        &self,
        input: CallEffectInput<'_>,
        _: &dyn PureCompileControl,
    ) -> Result<CallEffects, FunctionEffectOwnerError<Self::Error>> {
        Ok(CallEffects {
            value_stability: self.0.value_stability,
            own_row_error: self.0.own_row_error,
            failure_behavior: self.0.failure_behavior,
            null_behavior: self.0.null_behavior.clone(),
            argument_control: self.0.argument_control,
            instance_state: self.0.instance_state,
            observable_effects: self.0.observable_effects,
            environment: Box::new([]),
            proof_scope: input.proof_scope,
        })
    }
}

fn contract() -> Arc<TableCallContract> {
    let owner = Owner(FunctionEffectDeclaration {
        value_stability: FunctionVolatility::Immutable,
        own_row_error: FunctionIntrinsicRowError::NoRowError,
        failure_behavior: FunctionFailureBehavior::Propagate,
        null_behavior: FunctionNullBehavior::CalledOnNull,
        argument_control: ArgumentControl::Table,
        instance_state: FunctionInstanceState::TableInstance,
        observable_effects: ObservableEffects::NONE,
        environment_dependencies: Box::new([]),
    });
    let ty = FunctionValueType::new(DataType::Int64, false);
    let selected = Arc::new(FunctionBindingSelection {
        overload: FunctionOverloadId::try_new("fixture/table/expansion").unwrap(),
        argument_types: novarocks_scalar_types::FunctionArgumentTypes::from_pure_boxed(Box::new([
            FunctionArgumentType::Value(ty.clone()),
        ])),
        result_type: FunctionResultType::Relation(
            novarocks_scalar_types::FunctionParameterTypes::from_pure_boxed(Box::new([ty.clone()])),
        ),
        aggregate: None,
    });
    let uses = [Some(ExpressionUseId::new(1))];
    let input = CallEffectInput {
        context: RelationEffectContext::call(RelationCallId::new(0)).into(),
        argument_uses: CallArgumentUses::SelectedChannels(&uses),
        function_id: &FunctionId::try_new("fixture/table/owner").unwrap(),
        kind: FunctionKind::Table,
        selected: selected.as_ref(),
        request: FunctionBindingRequest {
            expected_result_type: None,
            arguments: &[FunctionArgument::Value {
                value_type: ty,
                constant: None,
            }],
            logical_argument_count: 1,
        },
        environment: &[],
        parameters: &SemanticParameters::default(),
        decimal_overflow_policy: DecimalOverflowPolicy::ReportError,
        proof_scope: CallProofScope::Unconditional,
    };
    let receipt = refine_call_effects(&owner, input, &RecipeControl).unwrap();
    let call =
        FunctionCallContract::from_refined(input, &receipt, selected.clone(), &RecipeControl)
            .unwrap();
    Arc::new(TableCallContract::try_new(Arc::new(call), &RecipeControl).unwrap())
}

#[derive(Debug)]
struct Kernel {
    contract: Arc<TableCallContract>,
    result: Result<Box<[ArrayRef]>, KernelFailure>,
    calls: AtomicUsize,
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
        Ok(vec![2])
    }
    fn expand(
        &self,
        _: &[ArrayRef],
        _: &[ExpansionRange],
        _: &dyn KernelEvaluationControl,
    ) -> Result<Box<[ArrayRef]>, KernelFailure> {
        self.calls.fetch_add(1, Ordering::Relaxed);
        self.result.clone()
    }
}

fn check_failure(result: Result<Box<[ArrayRef]>, KernelFailure>) {
    let kernel = Arc::new(Kernel {
        contract: contract(),
        result,
        calls: AtomicUsize::default(),
    });
    let mut expansion = TableExpansion::begin(
        kernel.clone(),
        1,
        vec![Arc::new(Int64Array::from(vec![1])) as ArrayRef],
        &RecipeControl,
    )
    .unwrap();
    let ranges = [ExpansionRange {
        parent: 0,
        start: 0,
        len: 2,
    }];
    let cause = expansion.expand(&ranges, &RecipeControl).unwrap_err();
    if let Err(expected) = &kernel.result {
        assert_eq!(&cause, expected);
    } else {
        assert!(matches!(cause, KernelFailure::Internal(_)));
    }
    assert_eq!(
        expansion.expand(&ranges, &RecipeControl).unwrap_err(),
        cause
    );
    assert_eq!(kernel.calls.load(Ordering::Relaxed), 1);
}

#[test]
fn rejects_incorrect_result_column_count_length_and_type() {
    check_failure(Ok(Box::new([])));
    check_failure(Ok(Box::new([
        Arc::new(Int64Array::from(vec![1])) as ArrayRef
    ])));
    check_failure(Ok(Box::new([
        Arc::new(Int32Array::from(vec![1, 2])) as ArrayRef
    ])));
}

#[test]
fn reentry_preserves_the_first_kernel_failure_without_calling_again() {
    check_failure(Err(KernelFailure::DeadlineExceeded));
}
