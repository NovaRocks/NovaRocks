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
fn argument(ty: FunctionValueType) -> FunctionArgument {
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

#[test]
fn in_list_installs_candidate_group_control() {
    let in_list = novarocks_scalar_types::OperatorFunction::InList;
    let sealed = testkit::installed_bundles(&[&novarocks_value_functions::ValueFunctions]);
    let probe = FunctionValueType::new(DataType::Int64, false);
    let arguments = [
        argument(probe.clone()),
        FunctionArgument::CandidateGroup {
            element_type: probe.clone(),
            members: Box::new([FunctionCandidate {
                value_type: probe,
                constant: None,
            }]),
        },
    ];
    let binding = sealed
        .metadata()
        .resolve_bound_trusted_by_id(
            &in_list.function_id(),
            FunctionKind::Scalar,
            request(&arguments),
            binding_test_control(),
        )
        .unwrap();
    let in_group = sealed
        .installed_overload_observed(
            &binding.function_id,
            binding.kind,
            &binding.selected.overload,
            binding_test_control(),
        )
        .unwrap();
    let installed = in_group.checked_installation().unwrap().identity();
    assert_eq!(
        installed.implementation.abi,
        PureKernelAbi::ControlIntrinsicV1
    );
    assert_eq!(
        in_group.effects().argument_control,
        novarocks_scalar_types::ArgumentControl::CandidateGroup
    );
}

#[test]
fn candidate_group_prepares_above_the_ordinary_argument_limit() {
    use arrow_schema::DataType;
    use novarocks_functions::{
        CallArgumentUses, CallEffectInput, FunctionArgument, FunctionArgumentType,
        FunctionBindingRequest, FunctionCandidate, FunctionIntrinsicRowError, FunctionValueType,
        MAX_CALL_EFFECT_ARGUMENTS, PreparedPureKernel, PureCallPreparation,
        ScopedExpressionEffects,
    };
    use novarocks_scalar_types::{
        CallProofScope, DecimalOverflowPolicy, EvaluationDemand, EvaluationRegionId,
        ExpressionEffectContext, ExpressionUseId, SemanticParameters,
    };
    use std::sync::Arc;

    let catalog = testkit::bundle_metadata(&[&novarocks_value_functions::ValueFunctions]);
    let function = novarocks_scalar_types::OperatorFunction::InList.function_id();
    let control = novarocks_functions::binding_test_control();
    let probe_type = FunctionValueType::new(DataType::Int64, false);
    let element_type = FunctionValueType::new(DataType::Int64, true);
    let member_count = MAX_CALL_EFFECT_ARGUMENTS + 1;
    let mut members = vec![
        FunctionCandidate {
            value_type: probe_type.clone(),
            constant: None,
        };
        member_count
    ];
    members[0].value_type = element_type.clone();
    let arguments = [
        FunctionArgument::Value {
            value_type: probe_type,
            constant: None,
        },
        FunctionArgument::CandidateGroup {
            element_type,
            members: members.into_boxed_slice(),
        },
    ];
    let request = FunctionBindingRequest {
        arguments: &arguments,
        logical_argument_count: 2,
        expected_result_type: None,
    };
    let binding = catalog
        .resolve_bound_trusted_by_id(&function, FunctionKind::Scalar, request, control)
        .unwrap();
    assert_eq!(binding.logical_argument_count, 2);
    assert!(matches!(
        binding.selected.argument_types.as_ref(),
        [
            FunctionArgumentType::Value(_),
            FunctionArgumentType::CandidateGroup { .. }
        ]
    ));

    let selected = Arc::new(binding.selected);
    let context = ExpressionEffectContext {
        use_id: ExpressionUseId::new(0),
        region: EvaluationRegionId::new(0),
        demand: EvaluationDemand::Value,
    };
    let parameters = SemanticParameters::default();
    let uses: Vec<_> = (2..2 + member_count as u32)
        .map(ExpressionUseId::new)
        .collect();
    let input = CallEffectInput {
        context: context.into(),
        argument_uses: CallArgumentUses::CandidateGroup {
            probe: ExpressionUseId::new(1),
            candidates: &uses,
        },
        function_id: &function,
        kind: FunctionKind::Scalar,
        selected: &selected,
        request,
        environment: &[],
        parameters: &parameters,
        decimal_overflow_policy: DecimalOverflowPolicy::OutputNull,
        proof_scope: CallProofScope::Unconditional,
    };
    let options = || PureCallPreparation::ControlIntrinsic {
        arguments: ScopedExpressionEffects::pure_value(context),
    };
    let prepared = catalog
        .prepare_fresh_selected(input, Arc::clone(&selected), options(), control)
        .unwrap();
    let PreparedPureKernel::Membership(membership) = prepared.prepared() else {
        panic!("expected installed membership");
    };
    assert_eq!(membership.call().logical_argument_count(), 2);
    assert_eq!(
        membership.call().effects().own_row_error,
        FunctionIntrinsicRowError::NoRowError
    );
    assert!(
        membership
            .comparison()
            .streaming_equality()
            .unwrap()
            .right_type()
            .nullable()
    );
    assert_eq!(membership.call().selected().argument_types.len(), 2);

    let wrong_use = CallEffectInput {
        argument_uses: CallArgumentUses::CandidateGroup {
            probe: ExpressionUseId::new(1),
            candidates: &uses[1..],
        },
        ..input
    };
    assert!(
        catalog
            .prepare_fresh_selected(wrong_use, Arc::clone(&selected), options(), control,)
            .is_err()
    );
}
