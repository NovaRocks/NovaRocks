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

//! Binding and preparation for call cases, independent of the kernel variant.

use std::{borrow::Cow, sync::Arc};

use novarocks_type_contract::{
    CallEffectContext, CallEffects, CallProofScope, DecimalOverflowPolicy, EvaluationDemand,
    EvaluationRegionId, ExpressionEffectContext, ExpressionUseId, OperatorFunction,
    PureCompileControl, SemanticParameterRef, SemanticParameters,
};

use crate::{
    CallArgumentUses, CallEffectInput, EngineFunctionCatalog, FunctionArgument,
    FunctionBindingError, FunctionBindingRequest, FunctionBindingSelection, FunctionCallContract,
    FunctionId, FunctionKind, FunctionOverloadId, FunctionSpecializationFailure,
    PureCallPreparation, PureCallSpecialization, PureEngineFunctionCatalog,
    PureImplementationDeclaration, PurePreparationSource, ResolvedFunctionBinding,
    ScopedExpressionEffects,
};

/// Select a production binding entry without interpreting function names or carriers.
#[derive(Clone, Copy, Debug)]
pub enum CallBinding<'a> {
    User(&'a str),
    Trusted(&'a FunctionId),
    Operator(OperatorFunction),
    Exact {
        function: &'a FunctionId,
        overload: &'a FunctionOverloadId,
    },
}

impl CallBinding<'_> {
    pub fn bind(
        self,
        catalogue: &EngineFunctionCatalog,
        kind: FunctionKind,
        request: FunctionBindingRequest<'_>,
        control: &dyn PureCompileControl,
    ) -> Result<BoundCall, FunctionBindingError> {
        let resolved = match self {
            CallBinding::User(name) => catalogue.resolve_bound_user(name, kind, request, control),
            CallBinding::Trusted(function) => {
                catalogue.resolve_bound_trusted_by_id(function, kind, request, control)
            }
            CallBinding::Operator(operator) => catalogue.resolve_bound_trusted_by_id(
                &operator.function_id(),
                kind,
                request,
                control,
            ),
            CallBinding::Exact { function, overload } => {
                return catalogue
                    .select_exact_overload_observed(function, kind, overload, request, control)
                    .map(|selected| BoundCall {
                        function_id: function.clone(),
                        kind,
                        selected,
                    });
            }
        }?;
        let ResolvedFunctionBinding {
            function_id,
            selected,
            ..
        } = resolved;
        Ok(BoundCall {
            function_id,
            kind,
            selected: Arc::new(selected),
        })
    }
}

#[derive(Clone, Debug)]
pub enum CaseArgumentUses<'a> {
    SelectedChannels(Vec<Option<ExpressionUseId>>),
    Explicit(CallArgumentUses<'a>),
}

impl<'a> CaseArgumentUses<'a> {
    fn borrow(&self) -> CallArgumentUses<'_> {
        match self {
            Self::SelectedChannels(uses) => CallArgumentUses::SelectedChannels(uses),
            Self::Explicit(uses) => *uses,
        }
    }
}

/// The original declaration and context used by every preparation of this case.
pub struct CallCase<'a> {
    pub name: &'a str,
    pub catalogue: &'a PureEngineFunctionCatalog,
    pub kind: FunctionKind,
    pub binding: CallBinding<'a>,
    pub request: FunctionBindingRequest<'a>,
    pub context: CallEffectContext,
    pub argument_uses: CaseArgumentUses<'a>,
    pub environment: &'a [SemanticParameterRef],
    pub parameters: Cow<'a, SemanticParameters>,
    pub decimal_overflow_policy: DecimalOverflowPolicy,
    pub proof_scope: CallProofScope,
    pub preparation: PureCallPreparation,
}

impl<'a> CallCase<'a> {
    /// An unconditional value call without result-type constraints or environment.
    pub fn scalar(
        name: &'a str,
        catalogue: &'a PureEngineFunctionCatalog,
        binding: CallBinding<'a>,
        arguments: &'a [FunctionArgument],
    ) -> Self {
        let context = ExpressionEffectContext {
            use_id: ExpressionUseId::new(1),
            region: EvaluationRegionId::new(1),
            demand: EvaluationDemand::Value,
        };
        let uses = arguments
            .iter()
            .enumerate()
            .map(|(index, _)| {
                Some(ExpressionUseId::new(
                    u32::try_from(index + 2).expect("scalar fixture argument use fits in u32"),
                ))
            })
            .collect();
        Self {
            name,
            catalogue,
            kind: FunctionKind::Scalar,
            binding,
            request: FunctionBindingRequest {
                arguments,
                logical_argument_count: arguments.len(),
                expected_result_type: None,
            },
            context: context.into(),
            argument_uses: CaseArgumentUses::SelectedChannels(uses),
            environment: &[],
            parameters: Cow::Owned(SemanticParameters::default()),
            decimal_overflow_policy: DecimalOverflowPolicy::ReportError,
            proof_scope: CallProofScope::Unconditional,
            preparation: PureCallPreparation::Scalar {
                arguments: ScopedExpressionEffects::pure_value(context),
            },
        }
    }

    pub fn bind(
        &self,
        control: &dyn PureCompileControl,
    ) -> Result<BoundCall, FunctionBindingError> {
        self.binding
            .bind(self.catalogue.metadata(), self.kind, self.request, control)
    }

    pub fn prepare_fresh(
        &self,
        bound: &BoundCall,
        control: &dyn PureCompileControl,
    ) -> Result<PureCallSpecialization, FunctionSpecializationFailure> {
        self.catalogue.prepare_fresh(
            self.input(bound),
            Arc::clone(&bound.selected),
            self.preparation.clone(),
            control,
        )
    }

    pub fn prepare_frozen(
        &self,
        bound: &BoundCall,
        effects: &CallEffects,
        control: &dyn PureCompileControl,
    ) -> Result<PureCallSpecialization, FunctionSpecializationFailure> {
        self.catalogue.prepare_frozen(
            self.input(bound),
            Arc::clone(&bound.selected),
            effects,
            self.preparation.clone(),
            control,
        )
    }

    fn input<'b>(&'b self, bound: &'b BoundCall) -> CallEffectInput<'b> {
        CallEffectInput {
            context: self.context,
            argument_uses: self.argument_uses.borrow(),
            function_id: &bound.function_id,
            kind: bound.kind,
            selected: &bound.selected,
            request: self.request,
            environment: self.environment,
            parameters: &self.parameters,
            decimal_overflow_policy: self.decimal_overflow_policy,
            proof_scope: self.proof_scope,
        }
    }
}

#[derive(Debug)]
pub struct BoundCall {
    pub function_id: FunctionId,
    pub kind: FunctionKind,
    pub selected: Arc<FunctionBindingSelection>,
}

#[derive(Debug, Eq, PartialEq)]
pub enum PreparedCallMismatch {
    Source {
        expected: PurePreparationSource,
        actual: PurePreparationSource,
    },
    Selection {
        source: PurePreparationSource,
    },
    Contract {
        expected: Box<FunctionCallContract>,
        actual: Box<FunctionCallContract>,
    },
    Implementation {
        expected: PureImplementationDeclaration,
        actual: PureImplementationDeclaration,
    },
}

/// A single selected signature and its two production preparation routes.
#[derive(Debug)]
pub struct PreparedCallPair {
    bound: BoundCall,
    fresh: PureCallSpecialization,
    frozen: PureCallSpecialization,
}

impl PreparedCallPair {
    pub fn try_new(
        bound: BoundCall,
        fresh: PureCallSpecialization,
        frozen: PureCallSpecialization,
    ) -> Result<Self, PreparedCallMismatch> {
        for (prepared, expected) in [
            (&fresh, PurePreparationSource::Fresh),
            (&frozen, PurePreparationSource::Frozen),
        ] {
            if prepared.source() != expected {
                return Err(PreparedCallMismatch::Source {
                    expected,
                    actual: prepared.source(),
                });
            }
            if !Arc::ptr_eq(prepared.call_contract().selected_owner(), &bound.selected) {
                return Err(PreparedCallMismatch::Selection { source: expected });
            }
        }
        if fresh.call_contract() != frozen.call_contract() {
            return Err(PreparedCallMismatch::Contract {
                expected: Box::new(fresh.call_contract().clone()),
                actual: Box::new(frozen.call_contract().clone()),
            });
        }
        if fresh.implementation() != frozen.implementation() {
            return Err(PreparedCallMismatch::Implementation {
                expected: fresh.implementation().clone(),
                actual: frozen.implementation().clone(),
            });
        }
        Ok(Self {
            bound,
            fresh,
            frozen,
        })
    }

    pub fn bound(&self) -> &BoundCall {
        &self.bound
    }

    pub fn fresh(&self) -> &PureCallSpecialization {
        &self.fresh
    }

    pub fn frozen(&self) -> &PureCallSpecialization {
        &self.frozen
    }

    pub fn call_effects(&self) -> &CallEffects {
        self.fresh.call_contract().effects()
    }
}
