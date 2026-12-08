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

//! Each installed scalar row shares its binding, effects and CPU preparation owner.

use std::sync::Arc;

use arrow_schema::DataType;

use novarocks_type_contract::{
    ArgumentControl, CallEffects, CallProofScope, CompileCheckpoints, CompilePhase,
    FunctionEffectDeclaration, FunctionInstanceState, FunctionNullBehavior, ObservableEffects,
    PureCompileControl,
};

use super::catalogue::BuiltinScalarResolver;
use super::numeric_text::{self, NumericTextOp};
use crate::aggregate_host_allocator::HostAggregateAllocator;
use crate::kernel_control::{compile_failure, invalid};
use crate::variant_value::access;
use crate::{
    CallEffectInput, FunctionBindingDeclaration, FunctionBindingError, FunctionBindingRequest,
    FunctionBindingResolver, FunctionBindingSelection, FunctionCatalogError, FunctionDefinition,
    FunctionEffectOwner, FunctionEffectOwnerError, FunctionFailureBehavior, FunctionId,
    FunctionIntrinsicRowError, FunctionKind, FunctionVisibility, FunctionVolatility,
    KernelEvaluationControl, KernelFailure, PreparedScalarKernel, PureFunctionMetadataOwner,
    PureImplementationDeclaration, PureImplementationId, PureKernelAbi, PureScalarImplementation,
    ScalarCallContract, ScalarCallInput, ScalarKernelInstance, SelectedValues,
};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Operation {
    AssertTrue,
    TypeOf,
    Uuid,
    Bar,
    Bucket,
    SplitToMap,
    FromBase,
    ToBase,
    NumericText(NumericTextOp),
    Vector(super::vector_distance_owner::Operation),
    VariantAccess(access::Operation),
}

pub(super) fn operation(name: &str) -> Option<Operation> {
    Some(match name {
        "assert_true" => Operation::AssertTrue,
        "typeof" => Operation::TypeOf,
        "uuid" => Operation::Uuid,
        "bar" => Operation::Bar,
        "width_bucket" => Operation::Bucket,
        "split_to_map" => Operation::SplitToMap,
        "from_base" => Operation::FromBase,
        "to_base" => Operation::ToBase,
        "parse_data_size" | "parse_presto_data_size" => {
            Operation::NumericText(NumericTextOp::ParseDataSize)
        }
        "format_number" => Operation::NumericText(NumericTextOp::FormatNumber),
        access::SUBSCRIPT => Operation::VariantAccess(access::Operation::Subscript),
        access::IS_NULL => Operation::VariantAccess(access::Operation::IsNull),
        name => Operation::Vector(super::vector_distance_owner::operation(name)?),
    })
}

pub(super) fn effects(operation: Operation) -> FunctionEffectDeclaration {
    let random = operation == Operation::Uuid;
    FunctionEffectDeclaration {
        value_stability: if random {
            FunctionVolatility::Volatile
        } else {
            FunctionVolatility::Immutable
        },
        own_row_error: match operation {
            Operation::AssertTrue
            | Operation::Bucket
            | Operation::SplitToMap
            | Operation::FromBase
            | Operation::ToBase
            | Operation::NumericText(NumericTextOp::ParseDataSize)
            | Operation::Vector(_)
            | Operation::VariantAccess(access::Operation::Subscript) => {
                FunctionIntrinsicRowError::MayRaise
            }
            _ => FunctionIntrinsicRowError::NoRowError,
        },
        failure_behavior: FunctionFailureBehavior::Propagate,
        null_behavior: match operation {
            Operation::Bar
            | Operation::Bucket
            | Operation::SplitToMap
            | Operation::FromBase
            | Operation::ToBase
            | Operation::NumericText(_)
            | Operation::Vector(_)
            | Operation::VariantAccess(_) => FunctionNullBehavior::Strict,
            _ => FunctionNullBehavior::CalledOnNull,
        },
        argument_control: ArgumentControl::OrderedNull,
        instance_state: if random {
            FunctionInstanceState::ScalarInstance
        } else {
            FunctionInstanceState::None
        },
        observable_effects: ObservableEffects {
            rng_sampling: random,
            ..ObservableEffects::NONE
        },
        environment_dependencies: Box::new([]),
    }
}

pub(super) fn definition(
    name: &str,
    declaration: FunctionBindingDeclaration,
    resolver: BuiltinScalarResolver,
) -> Result<FunctionDefinition, FunctionCatalogError> {
    let owner = Arc::new(ScalarRowsOwner::new(name, declaration, resolver)?);
    let visibility = if matches!(
        owner.operation,
        Operation::AssertTrue | Operation::VariantAccess(access::Operation::Subscript)
    ) {
        FunctionVisibility::Hidden
    } else {
        FunctionVisibility::Public
    };
    FunctionDefinition::try_new_pure_scalar(name, visibility, owner).map_err(|error| {
        FunctionCatalogError::InvalidStableIdentity {
            subject: "builtin scalar row pure owner",
            value: error.to_string().into(),
        }
    })
}

pub(super) struct ScalarRowsOwner {
    operation: Operation,
    resolver: Arc<BuiltinScalarResolver>,
    declaration: FunctionBindingDeclaration,
    implementations: Box<[PureImplementationDeclaration]>,
}
impl ScalarRowsOwner {
    fn new(
        name: &str,
        declaration: FunctionBindingDeclaration,
        resolver: BuiltinScalarResolver,
    ) -> Result<Self, FunctionCatalogError> {
        let operation =
            operation(name).ok_or_else(|| FunctionCatalogError::InvalidStableIdentity {
                subject: "uninstalled scalar row",
                value: name.into(),
            })?;
        let function = format!("builtin.scalar/{name}/v1");
        let expected = effects(operation);
        if declaration.function_id().as_str() != function
            || declaration.kind() != FunctionKind::Scalar
            || declaration.overloads().iter().any(|overload| {
                overload.aggregate.is_some() || overload.effects.as_ref() != Some(&expected)
            })
        {
            return Err(FunctionCatalogError::InvalidStableIdentity {
                subject: "builtin scalar row pure declaration",
                value: declaration.function_id().as_str().into(),
            });
        }
        let implementation_version = if operation == Operation::Uuid { 2 } else { 1 };
        let implementation = PureImplementationId::try_new(format!(
            "builtin.scalar/{name}/selected-v{implementation_version}"
        ))?;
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
            operation,
            resolver: Arc::new(resolver),
            declaration,
            implementations,
        })
    }

    fn call_effects(&self, scope: CallProofScope) -> CallEffects {
        let base = effects(self.operation);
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

impl FunctionBindingResolver for ScalarRowsOwner {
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

impl PureFunctionMetadataOwner for ScalarRowsOwner {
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

impl FunctionEffectOwner for ScalarRowsOwner {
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

impl PureScalarImplementation for ScalarRowsOwner {
    crate::register_checked_pure_preparation!(scalar, "scalar-rows-profile-v1");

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
struct PreparedScalarRows {
    operation: Operation,
    contract: Arc<ScalarCallContract>,
}
impl PreparedScalarKernel for PreparedScalarRows {
    fn contract(&self) -> &Arc<ScalarCallContract> {
        &self.contract
    }

    fn instance_retained_upper_bound(&self) -> usize {
        match self.operation {
            Operation::Uuid => std::mem::size_of::<super::uuid_owner::Instance>(),
            Operation::VariantAccess(operation) => operation.instance_retained_upper_bound(),
            Operation::SplitToMap => std::mem::size_of::<super::split_to_map::Instance>(),
            Operation::TypeOf | Operation::Bar
                if self.contract.result_type().data_type() == &DataType::Utf8View =>
            {
                std::mem::size_of::<ScalarTextRowInstance>()
            }
            Operation::ToBase => std::mem::size_of::<ScalarTextRowInstance>(),
            Operation::NumericText(_) => {
                std::mem::size_of::<NumericTextInstance>()
                    + HostAggregateAllocator::metadata_allocation_bytes()
            }
            _ => std::mem::size_of::<ScalarRowsInstance>(),
        }
    }

    fn create_instance(&self) -> Result<Box<dyn ScalarKernelInstance>, KernelFailure> {
        self.create_instance_with_allocator(None)
    }

    fn create_instance_with_allocator(
        &self,
        allocator: Option<Arc<dyn crate::AggregateStateAllocator>>,
    ) -> Result<Box<dyn ScalarKernelInstance>, KernelFailure> {
        Ok(match self.operation {
            Operation::Uuid => Box::new(super::uuid_owner::Instance::default()),
            Operation::VariantAccess(operation) => return operation.create_instance(allocator),
            Operation::SplitToMap => Box::new(super::split_to_map::Instance(allocator)),
            Operation::TypeOf | Operation::Bar
                if self.contract.result_type().data_type() == &DataType::Utf8View =>
            {
                Box::new(ScalarTextRowInstance {
                    operation: self.operation,
                    allocator,
                })
            }
            Operation::ToBase => Box::new(ScalarTextRowInstance {
                operation: self.operation,
                allocator,
            }),
            Operation::NumericText(operation) => {
                Box::new(NumericTextInstance::try_new(operation, allocator)?)
            }
            _ => Box::new(ScalarRowsInstance(self.operation)),
        })
    }
}

struct ScalarRowsInstance(Operation);
impl ScalarKernelInstance for ScalarRowsInstance {
    fn evaluate<'a>(
        &mut self,
        input: ScalarCallInput<'_, 'a>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<SelectedValues<'a>, KernelFailure> {
        use super::{
            assert_true_owner, synopse_owner::TrinoSynopse, typeof_owner, vector_distance_owner,
        };
        match self.0 {
            Operation::AssertTrue => assert_true_owner::evaluate(input, control),
            Operation::TypeOf => typeof_owner::evaluate(input, control, None),
            Operation::Vector(operation) => {
                vector_distance_owner::evaluate(operation, input, control)
            }
            Operation::Bar => TrinoSynopse::Bar.evaluate(input, control, None),
            Operation::Bucket => TrinoSynopse::WidthBucket.evaluate(input, control, None),
            Operation::FromBase => super::radix_conversion::parse(input, control),
            Operation::SplitToMap
            | Operation::ToBase
            | Operation::NumericText(_)
            | Operation::Uuid
            | Operation::VariantAccess(_) => {
                Err(invalid("scalar row operation does not match its instance"))
            }
        }
    }

    fn retained_bytes(&self) -> usize {
        std::mem::size_of::<Self>()
    }
}

struct NumericTextInstance {
    operation: NumericTextOp,
    host: Option<Arc<dyn crate::AggregateStateAllocator>>,
    allocator: Option<HostAggregateAllocator>,
}

impl NumericTextInstance {
    fn try_new(
        operation: NumericTextOp,
        host: Option<Arc<dyn crate::AggregateStateAllocator>>,
    ) -> Result<Self, KernelFailure> {
        let allocator = host
            .as_ref()
            .map(|host| {
                if host.opaque_allocation_host().is_none() {
                    return Err(invalid("numeric text requires an opaque allocation host"));
                }
                HostAggregateAllocator::try_new(Arc::clone(host))
            })
            .transpose()?;
        Ok(Self {
            operation,
            host,
            allocator,
        })
    }
}

impl ScalarKernelInstance for NumericTextInstance {
    fn evaluate<'a>(
        &mut self,
        input: ScalarCallInput<'_, 'a>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<SelectedValues<'a>, KernelFailure> {
        numeric_text::evaluate(
            self.operation,
            input,
            control,
            self.host.as_ref(),
            self.allocator.as_ref(),
        )
    }

    fn retained_bytes(&self) -> usize {
        std::mem::size_of::<Self>()
            + self
                .allocator
                .as_ref()
                .map_or(0, HostAggregateAllocator::metadata_bytes)
    }
}

struct ScalarTextRowInstance {
    operation: Operation,
    allocator: Option<Arc<dyn crate::AggregateStateAllocator>>,
}

impl ScalarKernelInstance for ScalarTextRowInstance {
    fn evaluate<'a>(
        &mut self,
        input: ScalarCallInput<'_, 'a>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<SelectedValues<'a>, KernelFailure> {
        match self.operation {
            Operation::TypeOf => {
                super::typeof_owner::evaluate(input, control, self.allocator.as_ref())
            }
            Operation::Bar => super::synopse_owner::TrinoSynopse::Bar.evaluate(
                input,
                control,
                self.allocator.as_ref(),
            ),
            Operation::ToBase => {
                super::radix_conversion::format(input, control, self.allocator.as_ref())
            }
            _ => Err(invalid(
                "scalar text row operation does not match its instance",
            )),
        }
    }

    fn retained_bytes(&self) -> usize {
        std::mem::size_of::<Self>()
    }
}

impl ScalarRowsOwner {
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
                    "scalar row has no environment dependencies and requires an exact proof scope"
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
                    "scalar row preparation differs from its exact checked call",
                ));
            }
            work.flush().map_err(compile_failure)?;
            validate().map_err(|error| match error {
                FunctionBindingError::Control(error) => compile_failure(error),
                _ => invalid("scalar row preparation has a stale selected binding"),
            })?;
            let result_type = match self.operation {
                Operation::AssertTrue => DataType::Boolean,
                Operation::TypeOf
                | Operation::Bar
                | Operation::NumericText(NumericTextOp::FormatNumber) => {
                    let carrier = contract.result_type().data_type();
                    if !matches!(carrier, DataType::Utf8 | DataType::Utf8View) {
                        return Err(invalid(
                            "scalar text row result differs from its selected carrier",
                        ));
                    }
                    carrier.clone()
                }
                Operation::Uuid => DataType::FixedSizeBinary(16),
                Operation::Bucket | Operation::FromBase => DataType::Int64,
                Operation::NumericText(NumericTextOp::ParseDataSize) => DataType::Decimal128(38, 0),
                Operation::ToBase => {
                    let novarocks_type_contract::ValueKind::BoundedCharacter(character) =
                        contract.result_type().value_type().kind()
                    else {
                        return Err(invalid("to_base requires a bounded VARCHAR result"));
                    };
                    if character.kind() != novarocks_type_contract::CharacterKind::Varchar
                        || character.length() != 64
                    {
                        return Err(invalid("to_base requires VARCHAR(64)"));
                    }
                    DataType::Utf8View
                }
                Operation::SplitToMap => {
                    super::split_to_map::result_fields(contract.result_type().data_type())?;
                    contract.result_type().data_type().clone()
                }
                Operation::Vector(_) => DataType::Float64,
                Operation::VariantAccess(operation) => operation.result_carrier(),
            };
            let result_domain = match self.operation {
                Operation::Uuid => novarocks_type_contract::ValueLogicalType::Uuid,
                Operation::VariantAccess(access::Operation::Subscript) => {
                    novarocks_type_contract::ValueLogicalType::Variant
                }
                _ => novarocks_type_contract::ValueLogicalType::Physical,
            };
            if contract.result_type().logical_type() != result_domain
                || contract.result_type().data_type() != &result_type
            {
                return Err(invalid(
                    "scalar row result differs from its selected carrier",
                ));
            }
            Ok(Arc::new(PreparedScalarRows {
                contract,
                operation: self.operation,
            }) as Arc<dyn PreparedScalarKernel>)
        })();
        if result.as_ref().is_err_and(KernelFailure::is_interruption) {
            return result;
        }
        work.finish().map_err(compile_failure)?;
        result
    }
}

#[cfg(test)]
fn prepare_test_row_owner(
    name: &str,
    arguments: &[crate::FunctionArgument],
) -> Arc<dyn PreparedScalarKernel> {
    use crate::{ScopedExpressionEffects, specialize_scalar};
    use novarocks_type_contract::{
        DecimalOverflowPolicy, EvaluationDemand, EvaluationRegionId, ExpressionEffectContext,
        ExpressionUseId, SemanticParameters,
    };

    let (_, signatures) = super::registry::builtin_scalar_declarations()
        .into_iter()
        .find(|(candidate, _)| name == *candidate)
        .unwrap();
    let (declaration, resolver) =
        super::catalogue::scalar_definition_parts(name, &signatures, FunctionKind::Scalar).unwrap();
    let owner = ScalarRowsOwner::new(name, declaration, resolver).unwrap();
    let request = FunctionBindingRequest {
        arguments,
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
    let uses = (0..arguments.len())
        .map(|ordinal| Some(ExpressionUseId::new(42 + ordinal as u32)))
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

#[cfg(test)]
#[test]
fn assert_true_preserves_the_whole_selected_message_domain() {
    use crate::builtin::array_invocation_test_support::Control;
    use crate::{
        EvaluatedArgument, FunctionArgument, FunctionValueType, ScalarEvaluationInstance, Selection,
    };
    use arrow_array::{ArrayRef, BooleanArray, StringArray};

    let arguments = [DataType::Boolean, DataType::Utf8].map(|carrier| FunctionArgument::Value {
        value_type: FunctionValueType::new(carrier, true),
        constant: None,
    });
    let prepared = prepare_test_row_owner("assert_true", &arguments);
    assert!(!prepared.permits_selected_row_reuse());
    let mut kernel = ScalarEvaluationInstance::instantiate(prepared).unwrap();
    assert!(!kernel.permits_selected_row_reuse());

    let conditions: ArrayRef = Arc::new(BooleanArray::from(vec![true, false, true, false]));
    let messages: ArrayRef = Arc::new(StringArray::from(vec![
        Some("undemanded"),
        None,
        Some("first selected message"),
        Some("last selected message"),
    ]));
    let arguments = [
        EvaluatedArgument::Column(&conditions),
        EvaluatedArgument::Column(&messages),
    ];
    let result = kernel
        .evaluate(
            Selection::try_sparse(4, &[1, 2, 3]).unwrap(),
            &arguments,
            &Control::default(),
        )
        .unwrap();
    assert_eq!(
        result
            .errors()
            .iter()
            .map(|error| (error.selected_ordinal(), error.message()))
            .collect::<Vec<_>>(),
        [(0, "first selected message"), (2, "first selected message")]
    );
}

#[cfg(test)]
#[test]
fn split_to_map_view_publishes_exact_children_and_selected_row_errors() {
    use crate::builtin::array_invocation_test_support::Control;
    use crate::{
        EvaluatedArgument, FunctionArgument, FunctionValueType, ScalarEvaluationInstance, Selection,
    };
    use arrow_array::{Array, ArrayRef, MapArray, StringViewArray};

    let arguments = std::array::from_fn::<_, 3, _>(|_| FunctionArgument::Value {
        value_type: FunctionValueType::new(DataType::Utf8View, true),
        constant: None,
    });
    let prepared = prepare_test_row_owner("split_to_map", &arguments);
    let mut kernel = ScalarEvaluationInstance::instantiate(prepared).unwrap();
    let text: ArrayRef = Arc::new(StringViewArray::from(vec![
        Some("long selected key=;b=long selected value"),
        Some("ignored malformed"),
        Some(""),
        None,
        Some("k=v;k=w"),
    ]));
    let entry: ArrayRef = Arc::new(StringViewArray::from(vec![Some(";"); 5]));
    let pair: ArrayRef = Arc::new(StringViewArray::from(vec![Some("="); 5]));
    let args = [
        EvaluatedArgument::Column(&text),
        EvaluatedArgument::Column(&entry),
        EvaluatedArgument::Column(&pair),
    ];
    let result = kernel
        .evaluate(
            Selection::try_sparse(5, &[0, 2, 3, 4]).unwrap(),
            &args,
            &Control::default(),
        )
        .unwrap();
    assert_eq!(
        result
            .errors()
            .iter()
            .map(|error| error.selected_ordinal())
            .collect::<Vec<_>>(),
        vec![3]
    );
    let map = result.values().as_any().downcast_ref::<MapArray>().unwrap();
    assert_eq!(map.value_offsets(), &[0, 2, 2, 2, 2]);
    assert!(map.is_valid(1));
    assert!(map.is_null(2));
    assert!(map.is_null(3));
    let keys = map
        .keys()
        .as_any()
        .downcast_ref::<StringViewArray>()
        .unwrap();
    let values = map
        .values()
        .as_any()
        .downcast_ref::<StringViewArray>()
        .unwrap();
    assert_eq!(
        keys.iter().collect::<Vec<_>>(),
        vec![Some("long selected key"), Some("b")]
    );
    assert_eq!(
        values.iter().collect::<Vec<_>>(),
        vec![Some(""), Some("long selected value")]
    );
}

#[cfg(test)]
mod text_view_tests {
    use super::*;
    use crate::builtin::array_invocation_test_support::{Control, Host};
    use crate::{
        EvaluatedArgument, FunctionArgument, FunctionValueType, ScalarEvaluationInstance,
        ScopedExpressionEffects, Selection, specialize_scalar,
    };
    use arrow_array::{
        Array, ArrayRef, Float64Array, Int64Array, ListArray, StringArray, StringViewArray,
    };
    use arrow_buffer::{NullBuffer, OffsetBuffer};
    use arrow_schema::Field;
    use novarocks_type_contract::{
        DecimalOverflowPolicy, EvaluationDemand, EvaluationRegionId, ExpressionEffectContext,
        ExpressionUseId, SemanticParameters,
    };

    fn prepared(
        name: &str,
        types: &[FunctionValueType],
        target: &FunctionValueType,
    ) -> Arc<dyn PreparedScalarKernel> {
        let (_, signatures) = super::super::registry::builtin_scalar_declarations()
            .into_iter()
            .find(|(candidate, _)| candidate == name)
            .unwrap();
        let (declaration, resolver) = super::super::catalogue::scalar_definition_parts(
            name,
            &signatures,
            FunctionKind::Scalar,
        )
        .unwrap();
        let owner = ScalarRowsOwner::new(name, declaration, resolver).unwrap();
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
            expected_result_type: Some(target),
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
    fn typeof_view_uses_the_bound_nested_declaration_even_when_selected_input_is_null() {
        let values: ArrayRef = Arc::new(ListArray::new(
            Arc::new(Field::new("named-child", DataType::Utf8View, true)),
            OffsetBuffer::new(vec![0, 0, 1, 2].into()),
            Arc::new(StringViewArray::from(vec!["unselected", "selected"])),
            Some(NullBuffer::from(vec![false, true, true])),
        ));
        let types = [FunctionValueType::new(values.data_type().clone(), true)];
        let target = FunctionValueType::new(DataType::Utf8View, true);
        let prepared = prepared("typeof", &types, &target);
        assert_eq!(
            prepared.contract().result_type().data_type(),
            &DataType::Utf8View
        );
        let list_type = prepared.contract().value_argument_types().next().unwrap();
        let values = crate::test_value_ingress::array_for_binding(&values, list_type).unwrap();
        let host = Host::with_limit(1 << 20);
        let mut kernel =
            ScalarEvaluationInstance::instantiate_with_allocator(prepared, Some(host.clone()))
                .unwrap();
        let args = [EvaluatedArgument::Column(&values)];
        let result = kernel
            .evaluate(
                Selection::try_sparse(3, &[0, 2]).unwrap(),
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
            [Some("array(varchar)"), Some("array(varchar)")]
        );
        assert!(result.errors().is_empty());
        drop(result);
        drop(kernel);
        host.released();
    }

    #[test]
    fn bar_offsets_and_view_keep_identical_ansi_bytes_and_selected_nulls() {
        let types = [
            FunctionValueType::new(DataType::Float64, true),
            FunctionValueType::new(DataType::Int64, true),
        ];
        let percents: ArrayRef = Arc::new(Float64Array::from(vec![
            Some(0.5),
            Some(1.0),
            None,
            Some(1.0),
        ]));
        let widths: ArrayRef = Arc::new(Int64Array::from(vec![6, 1, 6, -1]));
        let args = [
            EvaluatedArgument::Column(&percents),
            EvaluatedArgument::Column(&widths),
        ];
        let selection = Selection::try_sparse(4, &[0, 2, 3]).unwrap();
        let host = Host::with_limit(1 << 20);
        for carrier in [DataType::Utf8, DataType::Utf8View] {
            let target = FunctionValueType::new(carrier.clone(), true);
            let prepared = prepared("bar", &types, &target);
            let mut kernel =
                ScalarEvaluationInstance::instantiate_with_allocator(prepared, Some(host.clone()))
                    .unwrap();
            let result = kernel
                .evaluate(selection, &args, &Control::default())
                .unwrap();
            assert!(result.errors().is_empty());
            assert_eq!(result.values().data_type(), &carrier);
            let data = result.values().as_any();
            let values: Vec<_> = match carrier {
                DataType::Utf8 => data.downcast_ref::<StringArray>().unwrap().iter().collect(),
                DataType::Utf8View => data
                    .downcast_ref::<StringViewArray>()
                    .unwrap()
                    .iter()
                    .collect(),
                _ => unreachable!(),
            };
            assert_eq!(
                values,
                [
                    Some("\x1b[38;5;196m█\x1b[38;5;208m█\x1b[38;5;220m█\x1b[0m   "),
                    None,
                    Some("\x1b[0m")
                ],
            );
        }
        host.released();
    }
}
