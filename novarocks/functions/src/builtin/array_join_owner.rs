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

//! Binding and hosted execution of the Trino array_join overload.

use std::sync::Arc;

use novarocks_type_contract::{
    ArgumentControl, CallEffects, CallProofScope, CompileCheckpoints, CompilePhase,
    FunctionEffectDeclaration, FunctionInstanceState, FunctionNullBehavior, ObservableEffects,
    PureCompileControl,
};

use super::catalogue::BuiltinScalarResolver;
use crate::AggregateStateAllocator;
use crate::aggregate_host_allocator::HostAggregateAllocator;
use crate::kernel_control::{compile_failure, invalid};
use crate::{
    CallEffectInput, FunctionBindingDeclaration, FunctionBindingError, FunctionBindingRequest,
    FunctionBindingResolver, FunctionBindingSelection, FunctionCatalogError, FunctionDefinition,
    FunctionEffectOwner, FunctionEffectOwnerError, FunctionFailureBehavior, FunctionId,
    FunctionIntrinsicRowError, FunctionKind, FunctionVisibility, FunctionVolatility,
    KernelEvaluationControl, KernelFailure, PreparedScalarKernel, PureFunctionMetadataOwner,
    PureImplementationDeclaration, PureImplementationId, PureKernelAbi, PureScalarImplementation,
    ScalarCallContract, ScalarCallInput, ScalarKernelInstance, SelectedValues,
};

pub(super) fn effects() -> FunctionEffectDeclaration {
    FunctionEffectDeclaration {
        value_stability: FunctionVolatility::Immutable,
        own_row_error: FunctionIntrinsicRowError::MayRaise,
        failure_behavior: FunctionFailureBehavior::Propagate,
        null_behavior: FunctionNullBehavior::Strict,
        argument_control: ArgumentControl::OrderedNull,
        instance_state: FunctionInstanceState::None,
        observable_effects: ObservableEffects::NONE,
        environment_dependencies: Box::new([]),
    }
}

pub(super) fn definition(
    name: &str,
    declaration: FunctionBindingDeclaration,
    resolver: BuiltinScalarResolver,
) -> Result<FunctionDefinition, FunctionCatalogError> {
    let owner = Arc::new(ArrayJoinOwner::new(name, declaration, resolver)?);
    FunctionDefinition::try_new_pure_scalar(name, FunctionVisibility::Public, owner).map_err(
        |error| FunctionCatalogError::InvalidStableIdentity {
            subject: "builtin slice pure owner",
            value: error.to_string().into(),
        },
    )
}

struct ArrayJoinOwner {
    resolver: Arc<BuiltinScalarResolver>,
    declaration: FunctionBindingDeclaration,
    implementations: Box<[PureImplementationDeclaration]>,
}
impl ArrayJoinOwner {
    fn new(
        name: &str,
        declaration: FunctionBindingDeclaration,
        resolver: BuiltinScalarResolver,
    ) -> Result<Self, FunctionCatalogError> {
        if name != "array_join" {
            return Err(FunctionCatalogError::InvalidStableIdentity {
                subject: "builtin slice name",
                value: name.into(),
            });
        }
        let function = format!("builtin.scalar/{name}/v1");
        let expected = effects();
        if declaration.function_id().as_str() != function
            || declaration.kind() != FunctionKind::Scalar
            || declaration.overloads().len() != 2
            || declaration.overloads().iter().any(|overload| {
                overload.aggregate.is_some() || overload.effects.as_ref() != Some(&expected)
            })
        {
            return Err(FunctionCatalogError::InvalidStableIdentity {
                subject: "builtin slice pure declaration",
                value: declaration.function_id().as_str().into(),
            });
        }
        let implementation =
            PureImplementationId::try_new(format!("builtin.scalar/{name}/selected-v1"))?;
        let implementations = declaration
            .overloads()
            .iter()
            .map(|overload| PureImplementationDeclaration {
                overload: overload.identity.clone(),
                implementation: implementation.clone(),
                abi: PureKernelAbi::ScalarV1,
            })
            .collect();
        Ok(Self {
            resolver: Arc::new(resolver),
            declaration,
            implementations,
        })
    }

    fn call_effects(&self, scope: CallProofScope) -> CallEffects {
        let base = effects();
        CallEffects {
            value_stability: base.value_stability,
            own_row_error: base.own_row_error,
            failure_behavior: base.failure_behavior,
            null_behavior: base.null_behavior,
            argument_control: base.argument_control,
            instance_state: base.instance_state,
            observable_effects: base.observable_effects,
            environment: Box::new([]),
            proof_scope: scope,
        }
    }
}

impl FunctionBindingResolver for ArrayJoinOwner {
    fn resolve(
        &self,
        request: FunctionBindingRequest<'_>,
        control: &dyn PureCompileControl,
    ) -> Result<FunctionBindingSelection, FunctionBindingError> {
        self.resolver.resolve(request, control)
    }

    fn select_at_overload_observed(
        &self,
        overload: &crate::FunctionOverloadId,
        request: FunctionBindingRequest<'_>,
        control: &dyn PureCompileControl,
    ) -> Result<FunctionBindingSelection, FunctionBindingError> {
        self.resolver
            .select_at_overload_observed(overload, request, control)
    }

    fn validate_selected(
        &self,
        selected: &FunctionBindingSelection,
        request: FunctionBindingRequest<'_>,
        control: &dyn PureCompileControl,
    ) -> Result<(), FunctionBindingError> {
        self.resolver.validate_selected(selected, request, control)
    }
}

impl PureFunctionMetadataOwner for ArrayJoinOwner {
    fn binding_resolver_owner(self: Arc<Self>) -> crate::FunctionBindingResolverOwner {
        crate::FunctionBindingResolverOwner::fixed_scalar(Arc::clone(&self.resolver))
    }

    fn binding_declaration(&self) -> &FunctionBindingDeclaration {
        &self.declaration
    }

    fn implementation_declarations(&self) -> &[PureImplementationDeclaration] {
        &self.implementations
    }
}

impl FunctionEffectOwner for ArrayJoinOwner {
    crate::register_checked_effect_refinement!();

    type Error = FunctionBindingError;

    fn declaration(
        &self,
        function: &FunctionId,
        selected: &FunctionBindingSelection,
    ) -> Result<&FunctionEffectDeclaration, Self::Error> {
        if function != self.declaration.function_id() {
            return Err(FunctionBindingError::UnknownFunction);
        }
        self.declaration.effect_declaration(&selected.overload)
    }

    fn validate_and_refine(
        &self,
        input: CallEffectInput<'_>,
        control: &dyn PureCompileControl,
    ) -> Result<CallEffects, FunctionEffectOwnerError<Self::Error>> {
        self.refine_selected_core(input, control, || {
            self.validate_selected(input.selected, input.request, control)
        })
    }
    fn validate_and_refine_checked(
        &self,
        input: CallEffectInput<'_>,
        checked: &crate::CheckedCallEffectInput<'_>,
        control: &dyn PureCompileControl,
    ) -> Result<CallEffects, crate::CheckedOwnerFailure<FunctionEffectOwnerError<Self::Error>>>
    {
        self.refine_selected_core(input, control, || {
            checked.require_fixed_author(self.resolver.as_ref(), input)
        })
        .map_err(crate::CheckedOwnerFailure::Original)
    }
}

impl PureScalarImplementation for ArrayJoinOwner {
    crate::register_checked_pure_preparation!(scalar, "array-join-profile-v1");

    fn prepare_scalar(
        &self,
        input: CallEffectInput<'_>,
        contract: Arc<ScalarCallContract>,
        control: &dyn PureCompileControl,
    ) -> Result<Arc<dyn PreparedScalarKernel>, KernelFailure> {
        self.prepare_selected_core(input, contract, control, || {
            self.validate_selected(input.selected, input.request, control)
        })
    }
    fn prepare_scalar_checked(
        &self,
        input: CallEffectInput<'_>,
        checked: &crate::CheckedCallEffectInput<'_>,
        contract: Arc<ScalarCallContract>,
        control: &dyn PureCompileControl,
    ) -> Result<Arc<dyn PreparedScalarKernel>, crate::CheckedOwnerFailure<KernelFailure>> {
        self.prepare_selected_core(input, contract, control, || {
            checked.require_fixed_author(self.resolver.as_ref(), input)
        })
        .map_err(crate::CheckedOwnerFailure::Original)
    }
}

#[derive(Debug)]
struct PreparedArrayJoin {
    contract: Arc<ScalarCallContract>,
    cast: Arc<super::array_join::ElementCast>,
}
impl PreparedScalarKernel for PreparedArrayJoin {
    fn contract(&self) -> &Arc<ScalarCallContract> {
        &self.contract
    }

    fn instance_retained_upper_bound(&self) -> usize {
        size_of::<ArrayJoinInstance>() + HostAggregateAllocator::metadata_allocation_bytes()
    }

    fn instance_inline_allocation_bytes(&self) -> usize {
        size_of::<ArrayJoinInstance>()
    }

    fn create_instance(&self) -> Result<Box<dyn ScalarKernelInstance>, KernelFailure> {
        Err(invalid("array_join requires its scalar allocation host"))
    }

    fn create_instance_with_allocator(
        &self,
        host: Option<Arc<dyn AggregateStateAllocator>>,
    ) -> Result<Box<dyn ScalarKernelInstance>, KernelFailure> {
        let host = host
            .filter(|host| host.opaque_allocation_host().is_some())
            .ok_or_else(|| invalid("array_join requires its scalar allocation host"))?;
        let allocator = HostAggregateAllocator::try_new(Arc::clone(&host))?;
        Ok(Box::new(ArrayJoinInstance {
            host,
            allocator,
            cast: Arc::clone(&self.cast),
        }))
    }
}

struct ArrayJoinInstance {
    cast: Arc<super::array_join::ElementCast>,
    host: Arc<dyn AggregateStateAllocator>,
    allocator: HostAggregateAllocator,
}
impl ScalarKernelInstance for ArrayJoinInstance {
    fn evaluate<'a>(
        &mut self,
        input: ScalarCallInput<'_, 'a>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<SelectedValues<'a>, KernelFailure> {
        super::array_join::evaluate(input, control, &self.host, &self.allocator, &self.cast)
    }

    fn retained_bytes(&self) -> usize {
        size_of::<Self>() + self.allocator.metadata_bytes()
    }
}

impl ArrayJoinOwner {
    fn refine_selected_core(
        &self,
        input: CallEffectInput<'_>,
        control: &dyn PureCompileControl,
        validate: impl FnOnce() -> Result<(), FunctionBindingError>,
    ) -> Result<CallEffects, FunctionEffectOwnerError<FunctionBindingError>> {
        let mut work = CompileCheckpoints::try_new(control, CompilePhase::FunctionSpecialization)
            .map_err(FunctionEffectOwnerError::Control)?;
        let result = (|| {
            work.step().map_err(FunctionEffectOwnerError::Control)?;
            if input.function_id != self.declaration.function_id()
                || input.kind != FunctionKind::Scalar
            {
                return Err(FunctionBindingError::UnknownFunction.into());
            }
            if !input.environment.is_empty()
                || !matches!(input.proof_scope, CallProofScope::Unconditional)
                    && input.proof_scope != input.context.proof_scope()
            {
                return Err(FunctionBindingError::InvalidBinding(
                    "slice has no environment dependencies and requires an exact proof scope"
                        .into(),
                )
                .into());
            }
            work.flush().map_err(FunctionEffectOwnerError::Control)?;
            validate().map_err(|error| match error {
                FunctionBindingError::Control(error) => FunctionEffectOwnerError::Control(error),
                other => FunctionEffectOwnerError::Owner(other),
            })?;
            let result = self.call_effects(input.proof_scope);
            Ok(result)
        })();
        if matches!(&result, Err(FunctionEffectOwnerError::Control(_))) {
            return result;
        }
        work.finish().map_err(FunctionEffectOwnerError::Control)?;
        result
    }
    fn prepare_selected_core(
        &self,
        input: CallEffectInput<'_>,
        contract: Arc<ScalarCallContract>,
        control: &dyn PureCompileControl,
        validate: impl FnOnce() -> Result<(), FunctionBindingError>,
    ) -> Result<Arc<dyn PreparedScalarKernel>, KernelFailure> {
        let mut work = CompileCheckpoints::try_new(control, CompilePhase::FunctionSpecialization)
            .map_err(compile_failure)?;
        let result: Result<Arc<dyn PreparedScalarKernel>, KernelFailure> = (|| {
            work.step().map_err(compile_failure)?;
            if input.function_id != self.declaration.function_id()
                || input.kind != FunctionKind::Scalar
                || contract.function_id() != input.function_id
                || !std::ptr::eq(contract.selected(), input.selected)
                || novarocks_type_contract::CallEffectContext::from(contract.context())
                    != input.context
                || contract.decimal_overflow_policy() != input.decimal_overflow_policy
                || contract.effects() != &self.call_effects(input.proof_scope)
                || !input.environment.is_empty()
            {
                return Err(invalid(
                    "slice preparation differs from its exact checked call",
                ));
            }
            work.flush().map_err(compile_failure)?;
            validate().map_err(|error| match error {
                FunctionBindingError::Control(error) => compile_failure(error),
                _ => invalid("slice preparation has a stale selected binding"),
            })?;
            work.step().map_err(compile_failure)?;
            let cast = Arc::new(super::array_join::ElementCast::prepare(&contract, control)?);
            Ok(Arc::new(PreparedArrayJoin { contract, cast }) as Arc<dyn PreparedScalarKernel>)
        })();
        if result.as_ref().is_err_and(KernelFailure::is_interruption) {
            return result;
        }
        work.finish().map_err(compile_failure)?;
        result
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::builtin::array_invocation_test_support::{Control, Host};
    use crate::{
        EvaluatedArgument, FunctionArgument, FunctionValueType, ScalarEvaluationInstance,
        ScopedExpressionEffects, Selection, specialize_scalar,
    };
    use arrow_array::{Array, ArrayRef, Int64Array, ListArray, StringViewArray};
    use arrow_buffer::{NullBuffer, OffsetBuffer};
    use arrow_schema::{DataType, Field};
    use novarocks_type_contract::{
        DecimalOverflowPolicy, EvaluationDemand, EvaluationRegionId, ExpressionEffectContext,
        ExpressionUseId, SemanticParameters,
    };

    fn prepared(types: &[FunctionValueType]) -> Arc<dyn PreparedScalarKernel> {
        let (_, signatures) = super::super::registry::builtin_scalar_declarations()
            .into_iter()
            .find(|(name, _)| name == "array_join")
            .unwrap();
        let (declaration, resolver) = super::super::catalogue::scalar_definition_parts(
            "array_join",
            &signatures,
            FunctionKind::Scalar,
        )
        .unwrap();
        let owner = ArrayJoinOwner::new("array_join", declaration, resolver).unwrap();
        let arguments = types
            .iter()
            .cloned()
            .map(|value_type| FunctionArgument::Value {
                value_type,
                constant: None,
            })
            .collect::<Vec<_>>();
        let request = FunctionBindingRequest {
            arguments: &arguments,
            logical_argument_count: arguments.len(),
            expected_result_type: None,
        };
        let compile = crate::binding_test_control();
        let selected = Arc::new(owner.resolve(request, compile).unwrap());
        let context = ExpressionEffectContext {
            use_id: ExpressionUseId::new(41),
            region: EvaluationRegionId::new(7),
            demand: EvaluationDemand::Value,
        };
        let uses = (42..42 + types.len() as u32)
            .map(|id| Some(ExpressionUseId::new(id)))
            .collect::<Vec<_>>();
        let parameters = SemanticParameters::try_new([]).unwrap();
        specialize_scalar(
            &owner,
            CallEffectInput {
                context: context.into(),
                argument_uses: crate::CallArgumentUses::SelectedChannels(&uses),
                function_id: owner.declaration.function_id(),
                kind: FunctionKind::Scalar,
                selected: &selected,
                request,
                environment: &[],
                parameters: &parameters,
                decimal_overflow_policy: DecimalOverflowPolicy::OutputNull,
                proof_scope: CallProofScope::Unconditional,
            },
            selected.clone(),
            ScopedExpressionEffects::pure_value(context),
            compile,
        )
        .unwrap()
        .into_prepared()
    }

    #[test]
    fn array_join_view_list_keeps_empty_values_strict_nulls_and_selected_order() {
        let child: ArrayRef = Arc::new(StringViewArray::from(vec![
            Some("long selected value"),
            None,
            Some(""),
            Some("masked child"),
            Some("unselected"),
        ]));
        let list: ArrayRef = Arc::new(ListArray::new(
            Arc::new(Field::new("original-item", DataType::Utf8View, true)),
            OffsetBuffer::new(vec![0, 3, 4, 4, 5, 5].into()),
            child,
            Some(NullBuffer::from(vec![true, false, true, true, true])),
        ));
        let separator: ArrayRef = Arc::new(StringViewArray::from(vec![Some("::"); 5]));
        let fallback: ArrayRef = Arc::new(StringViewArray::from(vec![
            Some("missing"),
            Some("missing"),
            Some("missing"),
            Some("missing"),
            None,
        ]));
        let view = FunctionValueType::new(DataType::Utf8View, true);
        let types = [
            FunctionValueType::new(list.data_type().clone(), true),
            view.clone(),
            view,
        ];
        let prepared = prepared(&types);
        assert_eq!(
            prepared.contract().result_type().data_type(),
            &DataType::Utf8View
        );
        let list_type = prepared.contract().value_argument_types().next().unwrap();
        let list = crate::test_value_ingress::array_for_binding(&list, list_type).unwrap();
        let host = Host::with_limit(1 << 20);
        let mut instance =
            ScalarEvaluationInstance::instantiate_with_allocator(prepared, Some(host.clone()))
                .unwrap();
        let args = [
            EvaluatedArgument::Column(&list),
            EvaluatedArgument::Column(&separator),
            EvaluatedArgument::Column(&fallback),
        ];
        let result = instance
            .evaluate(
                Selection::try_sparse(5, &[0, 1, 2, 4]).unwrap(),
                &args,
                &Control::default(),
            )
            .unwrap();
        let values = result
            .values()
            .as_any()
            .downcast_ref::<StringViewArray>()
            .unwrap();
        assert_eq!(
            values.iter().collect::<Vec<_>>(),
            [Some("long selected value::missing::"), None, Some(""), None],
        );
        assert!(result.errors().is_empty());
        drop(result);
        drop(instance);
        host.released();
    }

    #[test]
    fn array_join_uses_its_original_element_cast_with_view_output() {
        let child: ArrayRef = Arc::new(Int64Array::from(vec![Some(123), None, Some(-456)]));
        let list: ArrayRef = Arc::new(ListArray::new(
            Arc::new(Field::new("item", DataType::Int64, true)),
            OffsetBuffer::new(vec![0, 3].into()),
            child,
            None,
        ));
        let separator: ArrayRef = Arc::new(StringViewArray::from(vec![Some("|")]));
        let types = [
            FunctionValueType::new(list.data_type().clone(), true),
            FunctionValueType::new(DataType::Utf8View, true),
        ];
        let prepared = prepared(&types);
        let host = Host::with_limit(1 << 20);
        let mut instance =
            ScalarEvaluationInstance::instantiate_with_allocator(prepared, Some(host.clone()))
                .unwrap();
        let args = [
            EvaluatedArgument::Column(&list),
            EvaluatedArgument::Column(&separator),
        ];
        let result = instance
            .evaluate(Selection::all(1), &args, &Control::default())
            .unwrap();
        let values = result
            .values()
            .as_any()
            .downcast_ref::<StringViewArray>()
            .unwrap();
        assert_eq!(values.value(0), "123|-456");
        assert!(result.errors().is_empty());
        drop(result);
        drop(instance);
        host.released();
    }
}
