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

//! Immutable __map_element_at binding, eager effects and original-core preparation owner.

use std::sync::Arc;

use novarocks_type_contract::{
    ArgumentControl, CallEffects, CallProofScope, CompileCheckpoints, CompilePhase,
    FunctionEffectDeclaration, FunctionInstanceState, FunctionNullBehavior, ObservableEffects,
    PureCompileControl,
};

use super::catalogue::BuiltinScalarResolver;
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

pub(super) fn operation(name: &str) -> bool {
    matches!(name, "__map_element_at" | "__map_subscript" | "element_at")
}

/// The legacy helper can accept a NULL probe. Trino's element and subscript
/// overloads demand both arguments with a non-NULL convention.
pub(super) fn effects(name: &str) -> FunctionEffectDeclaration {
    FunctionEffectDeclaration {
        value_stability: FunctionVolatility::Immutable,
        own_row_error: FunctionIntrinsicRowError::MayRaise,
        failure_behavior: FunctionFailureBehavior::Propagate,
        null_behavior: if name == "__map_element_at" {
            FunctionNullBehavior::StrictPositions(Box::new([0]))
        } else {
            FunctionNullBehavior::Strict
        },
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
    let owner = Arc::new(MapElementAtOwner::new(name, declaration, resolver)?);
    let visibility = if name == "__map_subscript" {
        FunctionVisibility::Hidden
    } else {
        FunctionVisibility::Public
    };
    FunctionDefinition::try_new_pure_scalar(name, visibility, owner).map_err(|error| {
        FunctionCatalogError::InvalidStableIdentity {
            subject: "builtin __map_element_at pure owner",
            value: error.to_string().into(),
        }
    })
}

struct MapElementAtOwner {
    resolver: Arc<BuiltinScalarResolver>,
    declaration: FunctionBindingDeclaration,
    implementations: Box<[PureImplementationDeclaration]>,
}
impl MapElementAtOwner {
    fn new(
        name: &str,
        declaration: FunctionBindingDeclaration,
        resolver: BuiltinScalarResolver,
    ) -> Result<Self, FunctionCatalogError> {
        if !operation(name) {
            return Err(FunctionCatalogError::InvalidStableIdentity {
                subject: "builtin __map_element_at name",
                value: name.into(),
            });
        }
        let function = format!("builtin.scalar/{name}/v1");
        let expected = effects(name);
        if declaration.function_id().as_str() != function
            || declaration.kind() != FunctionKind::Scalar
            || declaration.overloads().len() != if name == "element_at" { 3 } else { 2 }
            || declaration.overloads().iter().any(|overload| {
                overload.aggregate.is_some() || overload.effects.as_ref() != Some(&expected)
            })
        {
            return Err(FunctionCatalogError::InvalidStableIdentity {
                subject: "builtin __map_element_at pure declaration",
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

    fn call_effects(
        &self,
        selected: &FunctionBindingSelection,
        scope: CallProofScope,
    ) -> Result<CallEffects, FunctionBindingError> {
        let base = self.declaration.effect_declaration(&selected.overload)?;
        Ok(CallEffects {
            value_stability: base.value_stability,
            own_row_error: base.own_row_error,
            failure_behavior: base.failure_behavior,
            null_behavior: base.null_behavior.clone(),
            argument_control: base.argument_control,
            instance_state: base.instance_state,
            observable_effects: base.observable_effects,
            environment: Box::new([]),
            proof_scope: scope,
        })
    }
}

impl FunctionBindingResolver for MapElementAtOwner {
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

impl PureFunctionMetadataOwner for MapElementAtOwner {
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

impl FunctionEffectOwner for MapElementAtOwner {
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

impl PureScalarImplementation for MapElementAtOwner {
    crate::register_checked_pure_preparation!(scalar, "map-element-at-profile-v1");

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

#[derive(Debug, Clone)]
enum LookupMode {
    TrinoArray,
    Map(
        super::collection_selected::Operation,
        Arc<novarocks_value_arrays::hash_eq::PreparedKeyOperations>,
    ),
}

#[derive(Debug)]
struct PreparedMapElementAt {
    mode: LookupMode,
    contract: Arc<ScalarCallContract>,
}
impl PreparedScalarKernel for PreparedMapElementAt {
    fn contract(&self) -> &Arc<ScalarCallContract> {
        &self.contract
    }

    fn permits_selected_row_reuse(&self) -> bool {
        match &self.mode {
            LookupMode::Map(_, keys) => !keys.has_json_leaves(),
            LookupMode::TrinoArray => true,
        }
    }

    fn supports_scalar_broadcast(&self, ordinal: usize) -> bool {
        ordinal < 2 && self.contract.function_id().as_str() == "builtin.scalar/element_at/v1"
    }

    fn instance_retained_upper_bound(&self) -> usize {
        std::mem::size_of::<MapElementAtInstance>()
    }

    fn create_instance(&self) -> Result<Box<dyn ScalarKernelInstance>, KernelFailure> {
        Ok(Box::new(MapElementAtInstance(self.mode.clone())))
    }
}

struct MapElementAtInstance(LookupMode);
impl ScalarKernelInstance for MapElementAtInstance {
    fn evaluate<'a>(
        &mut self,
        input: ScalarCallInput<'_, 'a>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<SelectedValues<'a>, KernelFailure> {
        match &self.0 {
            LookupMode::TrinoArray => {
                super::array_access_selected::evaluate_element_at(input, control)
            }
            LookupMode::Map(operation, key) => {
                super::collection_selected::evaluate(*operation, Some(key), input, control)
            }
        }
    }

    fn retained_bytes(&self) -> usize {
        std::mem::size_of::<Self>()
    }
}

#[cfg(test)]
#[path = "map_element_at_owner_tests.rs"]
pub(super) mod tests;

impl MapElementAtOwner {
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
                    "__map_element_at has no environment dependencies and requires an exact proof scope"
                        .into(),
                )
                .into());
            }
            work.flush().map_err(FunctionEffectOwnerError::Control)?;
            validate().map_err(|error| match error {
                FunctionBindingError::Control(error) => FunctionEffectOwnerError::Control(error),
                other => FunctionEffectOwnerError::Owner(other),
            })?;
            Ok(self.call_effects(input.selected, input.proof_scope)?)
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
            let selected_effects = self
                .call_effects(input.selected, input.proof_scope)
                .map_err(|_| invalid("element_at preparation has a foreign overload"))?;
            if input.function_id != self.declaration.function_id()
                || input.kind != FunctionKind::Scalar
                || contract.function_id() != input.function_id
                || !std::ptr::eq(contract.selected(), input.selected)
                || novarocks_type_contract::CallEffectContext::from(contract.context())
                    != input.context
                || contract.decimal_overflow_policy() != input.decimal_overflow_policy
                || contract.effects() != &selected_effects
                || !input.environment.is_empty()
            {
                return Err(invalid(
                    "__map_element_at preparation differs from its exact checked call",
                ));
            }
            work.flush().map_err(compile_failure)?;
            validate().map_err(|error| match error {
                FunctionBindingError::Control(error) => compile_failure(error),
                _ => invalid("__map_element_at preparation has a stale selected binding"),
            })?;
            let collection = contract
                .value_argument_types()
                .next()
                .ok_or_else(|| invalid("element_at has no prepared collection"))?;
            let mode = if matches!(collection.data_type(), arrow_schema::DataType::List(_)) {
                super::array_access_selected::validate_profile(&contract, false, || {
                    work.step().map_err(compile_failure)
                })?;
                LookupMode::TrinoArray
            } else {
                use super::collection_selected::Operation;
                let operation =
                    if contract.function_id().as_str() == "builtin.scalar/__map_subscript/v1" {
                        Operation::MapSubscript
                    } else {
                        Operation::MapLookup
                    };
                super::collection_selected::validate_profile(operation, &contract, || {
                    work.step().map_err(compile_failure)
                })?;
                let key = collection
                    .child_at(0)
                    .ok_or_else(|| invalid("MAP lookup lacks its frozen key declaration"))?;
                let key = novarocks_value_arrays::hash_eq::PreparedKeyOperations::prepare_observed(
                    &key,
                    novarocks_type_contract::KeyRelation::Equal,
                    &mut |steps| {
                        for _ in 0..steps {
                            work.step().map_err(compile_failure)?;
                        }
                        Ok::<_, KernelFailure>(())
                    },
                )
                .map_err(|error| match error {
                    novarocks_value_arrays::hash_eq::KeyPreparationFailure::Caller(error) => error,
                    novarocks_value_arrays::hash_eq::KeyPreparationFailure::Unsupported(_) => {
                        invalid("MAP lookup has no prepared comparison for its key")
                    }
                })?;
                LookupMode::Map(operation, Arc::new(key))
            };
            work.step().map_err(compile_failure)?;
            // The prepared object retains the same canonical contract. Its body is
            // a static pure implementation and needs no live resolver or authority.
            Ok(Arc::new(PreparedMapElementAt { mode, contract }) as Arc<dyn PreparedScalarKernel>)
        })();
        if result.as_ref().is_err_and(KernelFailure::is_interruption) {
            return result;
        }
        work.finish().map_err(compile_failure)?;
        result
    }
}
