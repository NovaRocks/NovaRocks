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

//! FIRST_VALUE, LAST_VALUE and NTH_VALUE share the value window owner.

use std::sync::Arc;

use novarocks_scalar_types::{
    ArgumentControl, CallEffects, CallProofScope, CompileCheckpoints, CompilePhase,
    FunctionEffectDeclaration, FunctionInstanceState, FunctionNullBehavior, ObservableEffects,
    PureCompileControl,
};

use super::window_value::{PreparedValue, ValueOperation};
use novarocks_functions::authoring::fixed::FixedResolver;
use novarocks_functions::kernel_control::{compile_failure, invalid};
use novarocks_functions::{
    CallEffectInput, FunctionArgument, FunctionArgumentType, FunctionBindingDeclaration,
    FunctionBindingError, FunctionBindingRequest, FunctionBindingResolver,
    FunctionBindingSelection, FunctionCatalogError, FunctionDefinition, FunctionEffectOwner,
    FunctionEffectOwnerError, FunctionFailureBehavior, FunctionId, FunctionIntrinsicRowError,
    FunctionKind, FunctionResultType, FunctionVisibility, FunctionVolatility, KernelFailure,
    PreparedWindowKernel, PureFunctionMetadataOwner, PureImplementationDeclaration,
    PureWindowImplementation, WindowCallContract, WindowCallOptions,
};

/// Value windows inspect complete partitions, including SQL NULL inputs.
pub(super) fn effects() -> FunctionEffectDeclaration {
    FunctionEffectDeclaration {
        value_stability: FunctionVolatility::Immutable,
        own_row_error: FunctionIntrinsicRowError::NotRowEvaluated,
        failure_behavior: FunctionFailureBehavior::Propagate,
        null_behavior: FunctionNullBehavior::CalledOnNull,
        argument_control: ArgumentControl::Window,
        instance_state: FunctionInstanceState::WindowPartition,
        observable_effects: ObservableEffects::NONE,
        environment_dependencies: Box::new([]),
    }
}

fn nth_arguments(
    arguments: &[FunctionArgument],
    work: &mut CompileCheckpoints<'_>,
) -> Result<Option<Vec<FunctionArgument>>, FunctionBindingError> {
    if arguments.len() != 2 {
        return Err(FunctionBindingError::NoMatchingOverload);
    }
    super::window_offset_owner::binding_arguments(arguments, work)
}

pub(super) fn register(
    builder: &mut novarocks_functions::EngineFunctionCatalogBuilder,
) -> Result<(), FunctionCatalogError> {
    use novarocks_functions::authoring::{Signature, TypeSpec::*};
    for (name, operation) in [
        ("first_value", ValueOperation::First),
        ("last_value", ValueOperation::Last),
        ("nth_value", ValueOperation::Nth),
    ] {
        let registration = match operation {
            ValueOperation::First | ValueOperation::Last => super::registration(
                name,
                [Signature::new(vec![Any("T")], Any("T"))],
                effects(),
                None,
            )?,
            ValueOperation::Nth => super::registration(
                name,
                [Signature::new(vec![Any("T"), Int64], Any("T"))],
                effects(),
                Some(nth_arguments),
            )?,
        };
        let owner = Arc::new(WindowValueOwner {
            resolver: Arc::new(registration.resolver),
            declaration: registration.declaration,
            implementations: registration.implementations.into(),
            operation,
        });
        builder.register(
            FunctionDefinition::try_new_pure_window(name, FunctionVisibility::Public, owner)
                .map_err(|error| FunctionCatalogError::InvalidStableIdentity {
                    subject: "builtin window implementation",
                    value: error.to_string().into(),
                })?,
        )?;
    }
    Ok(())
}
pub(super) struct WindowValueOwner {
    resolver: Arc<FixedResolver>,
    declaration: FunctionBindingDeclaration,
    implementations: Box<[PureImplementationDeclaration]>,
    operation: ValueOperation,
}
impl WindowValueOwner {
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

impl FunctionBindingResolver for WindowValueOwner {
    fn resolve(
        &self,
        request: FunctionBindingRequest<'_>,
        control: &dyn PureCompileControl,
    ) -> Result<FunctionBindingSelection, FunctionBindingError> {
        self.resolver.resolve(request, control)
    }

    fn select_at_overload_observed(
        &self,
        overload: &novarocks_functions::FunctionOverloadId,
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

impl PureFunctionMetadataOwner for WindowValueOwner {
    fn binding_resolver_owner(
        self: Arc<Self>,
    ) -> novarocks_functions::FunctionBindingResolverOwner {
        novarocks_functions::FunctionBindingResolverOwner::fixed_scalar(Arc::clone(&self.resolver))
    }

    fn binding_declaration(&self) -> &FunctionBindingDeclaration {
        &self.declaration
    }

    fn implementation_declarations(&self) -> &[PureImplementationDeclaration] {
        &self.implementations
    }
}

impl FunctionEffectOwner for WindowValueOwner {
    novarocks_functions::register_checked_effect_refinement!();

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
        self.refine_core(input, control, || {
            self.validate_selected(input.selected, input.request, control)
        })
    }
    fn validate_and_refine_checked(
        &self,
        input: CallEffectInput<'_>,
        checked: &novarocks_functions::CheckedCallEffectInput<'_>,
        control: &dyn PureCompileControl,
    ) -> Result<
        CallEffects,
        novarocks_functions::CheckedOwnerFailure<FunctionEffectOwnerError<Self::Error>>,
    > {
        self.refine_core(input, control, || {
            checked.require_binding_author(self.resolver.as_ref(), input)
        })
        .map_err(novarocks_functions::CheckedOwnerFailure::Original)
    }
}

impl PureWindowImplementation for WindowValueOwner {
    novarocks_functions::register_checked_pure_preparation!(window, "window-value-profile-v1");

    fn prepare_window(
        &self,
        input: CallEffectInput<'_>,
        contract: Arc<WindowCallContract>,
        control: &dyn PureCompileControl,
    ) -> Result<Arc<dyn PreparedWindowKernel>, KernelFailure> {
        self.prepare_core(input, contract, control, || {
            self.validate_selected(input.selected, input.request, control)
        })
    }
    fn prepare_window_checked(
        &self,
        input: CallEffectInput<'_>,
        checked: &novarocks_functions::CheckedCallEffectInput<'_>,
        contract: Arc<WindowCallContract>,
        control: &dyn PureCompileControl,
    ) -> Result<
        Arc<dyn PreparedWindowKernel>,
        novarocks_functions::CheckedOwnerFailure<KernelFailure>,
    > {
        self.prepare_core(input, contract, control, || {
            checked.require_binding_author(self.resolver.as_ref(), input)
        })
        .map_err(novarocks_functions::CheckedOwnerFailure::Original)
    }
}

fn canonical_call(
    operation: ValueOperation,
    input: CallEffectInput<'_>,
    options: WindowCallOptions,
    work: &mut CompileCheckpoints<'_>,
) -> Result<(), KernelFailure> {
    let count = match operation {
        ValueOperation::First | ValueOperation::Last => 1,
        ValueOperation::Nth => 2,
    };
    work.step().map_err(compile_failure)?;
    if input.request.arguments.len() != count
        || input.request.logical_argument_count != count
        || input.selected.argument_types.len() != count
    {
        return Err(invalid(
            "value window requires its canonical argument count",
        ));
    }
    let channel = |index: usize, work: &mut CompileCheckpoints<'_>| {
        let (
            FunctionArgument::Value {
                value_type: actual, ..
            },
            FunctionArgumentType::Value(selected),
        ) = (
            &input.request.arguments[index],
            &input.selected.argument_types[index],
        )
        else {
            return Err(invalid("value window requires canonical value channels"));
        };
        if !actual.exactly_equals_observed::<KernelFailure>(selected, || {
            work.step().map_err(compile_failure)
        })? {
            return Err(invalid(
                "value window argument differs from its complete selected type",
            ));
        }
        Ok(selected)
    };
    let source = channel(0, work)?;
    if operation == ValueOperation::Nth {
        let offset = channel(1, work)?;
        if *offset.data_type() != arrow_schema::DataType::Int64
            || offset.logical_type() != novarocks_scalar_types::ValueLogicalType::Physical
        {
            return Err(invalid("NTH_VALUE requires a BIGINT offset"));
        }
    }
    let FunctionResultType::Scalar(result) = &input.selected.result_type else {
        return Err(invalid("value window preparation requires a scalar result"));
    };
    let exact = result.nullable()
        && result.same_value_domain_observed::<KernelFailure>(source, || {
            work.step().map_err(compile_failure)
        })?;
    work.step().map_err(compile_failure)?;
    if !exact
        || !novarocks_scalar_types::arrow_data_types_exact_observed::<KernelFailure>(
            source.data_type(),
            result.data_type(),
            || work.step().map_err(compile_failure),
        )?
    {
        return Err(invalid(
            "value window result differs from its complete nullable source domain",
        ));
    }
    let supported = options.frame().is_none_or(|frame| {
        frame.exclusion == novarocks_scalar_types::WindowFrameExclusion::NoOthers
    });
    work.step().map_err(compile_failure)?;
    if !supported {
        return Err(invalid(
            "value window requires the existing contiguous NO OTHERS geometry ABI",
        ));
    }
    // SQL's original frame/peer owner already normalizes and authors membership.
    // Preserve options verbatim; this owner does not derive defaults or ordering.
    Ok(())
}

impl WindowValueOwner {
    fn refine_core(
        &self,
        input: CallEffectInput<'_>,
        control: &dyn PureCompileControl,
        validate: impl FnOnce() -> Result<(), FunctionBindingError>,
    ) -> Result<CallEffects, FunctionEffectOwnerError<FunctionBindingError>> {
        let mut work = CompileCheckpoints::try_new(control, CompilePhase::FunctionSpecialization)
            .map_err(FunctionEffectOwnerError::Control)?;
        let result = (|| {
            let exact_header = input.function_id == self.declaration.function_id()
                && input.kind == FunctionKind::Window;
            work.step().map_err(FunctionEffectOwnerError::Control)?;
            if !exact_header {
                return Err(FunctionBindingError::UnknownFunction.into());
            }
            let exact_scope = input.environment.is_empty()
                && (matches!(input.proof_scope, CallProofScope::Unconditional)
                    || input.proof_scope == input.context.proof_scope());
            work.step().map_err(FunctionEffectOwnerError::Control)?;
            if !exact_scope {
                return Err(FunctionBindingError::InvalidBinding(
                    "window_value has no environment dependencies and requires an exact proof scope"
                        .into(),
                )
                .into());
            }
            work.flush().map_err(FunctionEffectOwnerError::Control)?;
            validate().map_err(|error| match error {
                FunctionBindingError::Control(error) => FunctionEffectOwnerError::Control(error),
                other => FunctionEffectOwnerError::Owner(other),
            })?;
            Ok(self.call_effects(input.proof_scope))
        })();
        if matches!(&result, Err(FunctionEffectOwnerError::Control(_))) {
            return result;
        }
        work.finish().map_err(FunctionEffectOwnerError::Control)?;
        result
    }
    fn prepare_core(
        &self,
        input: CallEffectInput<'_>,
        contract: Arc<WindowCallContract>,
        control: &dyn PureCompileControl,
        validate: impl FnOnce() -> Result<(), FunctionBindingError>,
    ) -> Result<Arc<dyn PreparedWindowKernel>, KernelFailure> {
        let mut work = CompileCheckpoints::try_new(control, CompilePhase::FunctionSpecialization)
            .map_err(compile_failure)?;
        let result: Result<Arc<dyn PreparedWindowKernel>, KernelFailure> = (|| {
            let exact_call = input.function_id == self.declaration.function_id()
                && input.kind == FunctionKind::Window
                && contract.call().function_id() == input.function_id
                && std::ptr::eq(contract.call().selected(), input.selected)
                && contract.call().context() == input.context
                && contract.call().decimal_overflow_policy() == input.decimal_overflow_policy
                && contract.call().effects() == &self.call_effects(input.proof_scope)
                && input.environment.is_empty();
            work.step().map_err(compile_failure)?;
            if !exact_call {
                return Err(invalid(
                    "window_value preparation differs from its exact checked call",
                ));
            }
            work.flush().map_err(compile_failure)?;
            validate().map_err(|error| match error {
                FunctionBindingError::Control(error) => compile_failure(error),
                _ => invalid("window_value preparation has a stale selected binding"),
            })?;
            canonical_call(self.operation, input, *contract.options(), &mut work)?;
            work.flush().map_err(compile_failure)?;
            // The prepared object retains the same canonical contract. Its body is
            // a static pure implementation and needs no live resolver or authority.
            let prepared = Arc::new(PreparedValue {
                contract,
                operation: self.operation,
            }) as Arc<dyn PreparedWindowKernel>;
            work.flush().map_err(compile_failure)?;
            Ok(prepared)
        })();
        if result.as_ref().is_err_and(KernelFailure::is_interruption) {
            return result;
        }
        work.finish().map_err(compile_failure)?;
        result
    }
}
