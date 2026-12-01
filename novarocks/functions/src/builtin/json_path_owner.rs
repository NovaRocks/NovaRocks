// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

use super::catalogue::BuiltinDynamicScalarResolver;
use crate::{
    CallEffectInput, FunctionBindingDeclaration, FunctionBindingError, FunctionBindingRequest,
    FunctionBindingResolver, FunctionBindingSelection, FunctionCatalogError, FunctionDefinition,
    FunctionEffectOwner, FunctionEffectOwnerError, FunctionFailureBehavior, FunctionId,
    FunctionIntrinsicRowError, FunctionKind, FunctionVisibility, FunctionVolatility,
    PureFunctionMetadataOwner, PureImplementationDeclaration, PureImplementationId, PureKernelAbi,
};
use novarocks_type_contract::{
    ArgumentControl, CallEffects, FunctionEffectDeclaration, FunctionInstanceState,
    FunctionNullBehavior, ObservableEffects, PureCompileControl,
};
use std::sync::Arc;

pub(super) const NAMES: &[&str] = &[
    "__json_path_exists",
    "__json_path_query",
    "__json_path_value",
];

pub(super) fn effects() -> FunctionEffectDeclaration {
    FunctionEffectDeclaration {
        value_stability: FunctionVolatility::Stable,
        own_row_error: FunctionIntrinsicRowError::MayRaise,
        failure_behavior: FunctionFailureBehavior::Propagate,
        null_behavior: FunctionNullBehavior::ControlDefined,
        argument_control: ArgumentControl::JsonPath,
        instance_state: FunctionInstanceState::None,
        observable_effects: ObservableEffects::NONE,
        environment_dependencies: Box::new([
            novarocks_type_contract::SemanticParameterKey::StatementStartUtc,
            novarocks_type_contract::SemanticParameterKey::TimeZone,
        ]),
    }
}

pub(super) fn definition(
    name: &str,
    declaration: FunctionBindingDeclaration,
    resolver: BuiltinDynamicScalarResolver,
) -> Result<FunctionDefinition, FunctionCatalogError> {
    let invalid_declaration = || FunctionCatalogError::InvalidStableIdentity {
        subject: "builtin SQL/JSON path declaration",
        value: declaration.function_id().as_str().into(),
    };
    let [overload] = declaration.overloads() else {
        return Err(invalid_declaration());
    };
    if declaration.kind() != FunctionKind::Scalar
        || overload.aggregate.is_some()
        || overload.effects.as_ref() != Some(&effects())
        || !NAMES.contains(&name)
    {
        return Err(invalid_declaration());
    }
    let implementations = Box::new([PureImplementationDeclaration {
        overload: overload.identity.clone(),
        implementation: PureImplementationId::try_new(format!("builtin.scalar/{name}/path-v1"))?,
        abi: PureKernelAbi::ControlIntrinsicV1,
    }]);
    let owner = Arc::new(JsonPathOwner {
        declaration,
        resolver: Arc::new(resolver),
        implementations,
    });
    FunctionDefinition::try_new_pure_control(name, FunctionVisibility::Hidden, owner).map_err(
        |error| FunctionCatalogError::InvalidStableIdentity {
            subject: "builtin SQL/JSON path implementation",
            value: error.to_string().into(),
        },
    )
}

struct JsonPathOwner {
    declaration: FunctionBindingDeclaration,
    resolver: Arc<BuiltinDynamicScalarResolver>,
    implementations: Box<[PureImplementationDeclaration]>,
}

impl FunctionBindingResolver for JsonPathOwner {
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

impl PureFunctionMetadataOwner for JsonPathOwner {
    fn binding_resolver_owner(self: Arc<Self>) -> crate::FunctionBindingResolverOwner {
        crate::FunctionBindingResolverOwner::dynamic_scalar(Arc::clone(&self.resolver))
    }
    fn binding_declaration(&self) -> &FunctionBindingDeclaration {
        &self.declaration
    }
    fn implementation_declarations(&self) -> &[PureImplementationDeclaration] {
        &self.implementations
    }

    fn admit_frozen_environment_observed(
        &self,
        _selected: &FunctionBindingSelection,
        environment: &[novarocks_type_contract::SemanticParameterRef],
        parameters: &novarocks_type_contract::SemanticParameters,
        control: &dyn PureCompileControl,
    ) -> Result<(), FunctionBindingError> {
        use novarocks_type_contract::SemanticParameterRef;
        for &reference in environment {
            control
                .checkpoint(
                    novarocks_type_contract::CompilePhase::FunctionSpecialization,
                    1,
                )
                .map_err(FunctionBindingError::Control)?;
            if !matches!(
                reference,
                SemanticParameterRef::STATEMENT_START | SemanticParameterRef::STATEMENT_TIME_ZONE
            ) || parameters.require(reference).is_err()
            {
                return Err(FunctionBindingError::InvalidBinding(
                    "SQL/JSON path references a foreign statement setting".into(),
                ));
            }
        }
        Ok(())
    }
}

impl FunctionEffectOwner for JsonPathOwner {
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
        crate::FunctionBindingResolver::validate_selected(
            self.resolver.as_ref(),
            input.selected,
            input.request,
            control,
        )
        .map_err(FunctionEffectOwnerError::Owner)?;
        self.refine(input)
    }

    fn validate_and_refine_checked(
        &self,
        input: CallEffectInput<'_>,
        checked: &crate::CheckedCallEffectInput<'_>,
        _: &dyn PureCompileControl,
    ) -> Result<CallEffects, crate::CheckedOwnerFailure<FunctionEffectOwnerError<Self::Error>>>
    {
        checked
            .require_binding_author(self.resolver.as_ref(), input)
            .map_err(|error| crate::CheckedOwnerFailure::Original(error.into()))?;
        self.refine(input)
            .map_err(crate::CheckedOwnerFailure::Original)
    }
}

impl JsonPathOwner {
    fn refine(
        &self,
        input: CallEffectInput<'_>,
    ) -> Result<CallEffects, FunctionEffectOwnerError<FunctionBindingError>> {
        let base = self
            .declaration(input.function_id, input.selected)
            .map_err(FunctionEffectOwnerError::Owner)?;
        let crate::CallArgumentUses::JsonPath { path, .. } = input.argument_uses else {
            return Err(FunctionEffectOwnerError::Owner(
                FunctionBindingError::InvalidBinding(
                    "SQL/JSON path requires its original checked request".into(),
                ),
            ));
        };
        let effects = crate::json_path::path_static_effects(
            &path.parts().policy,
            !input.environment.is_empty(),
        );
        Ok(CallEffects {
            value_stability: effects.own_effects.value_stability,
            own_row_error: if effects.own_effects.may_raise_row_error {
                FunctionIntrinsicRowError::MayRaise
            } else {
                FunctionIntrinsicRowError::NoRowError
            },
            failure_behavior: base.failure_behavior,
            null_behavior: base.null_behavior.clone(),
            argument_control: base.argument_control,
            instance_state: base.instance_state,
            observable_effects: base.observable_effects,
            environment: input.environment.into(),
            proof_scope: input.proof_scope,
        })
    }
}
