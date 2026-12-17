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

//! SQL application adapter for the Functions-owned builtin catalogue.
//!
//! Syntax admission, analyzer argument extraction and the SQL catalogue trait
//! remain here. Declarations, overload selection and result type policies live
//! in `novarocks_functions::builtin`; this adapter owns no second resolver.

#[cfg(test)]
mod selected_preparation_tests;
#[cfg(test)]
use novarocks_builtin_functions::build_builtin_engine_function_catalog;
#[cfg(test)]
use novarocks_builtin_functions::builtin_engine_function_catalog;
pub(crate) use novarocks_functions::resolve_bound_aggregate;

use std::sync::Arc;

use arrow::datatypes::DataType;
#[cfg(test)]
use novarocks_functions::{
    AggregateBindingDeclaration, AggregateOverloadMetadata, EngineFunctionCatalogBuilder,
    FunctionArgumentEvaluation, FunctionBindingDeclaration, FunctionBindingResolver,
    FunctionBindingSelection, FunctionFailureBehavior, FunctionId, FunctionOverloadDeclaration,
    FunctionOverloadId, FunctionSemantics,
};
use novarocks_functions::{
    EngineFunctionCatalog, FunctionArgument, FunctionArgumentType, FunctionBindingError,
    FunctionBindingRequest, FunctionDefinition, FunctionKind, FunctionResolutionError,
    FunctionResultType, FunctionValueType, FunctionVisibility, HigherOrderBindingCandidate,
    ResolvedAggregateSignature, ResolvedFunctionBinding,
};
use novarocks_scalar_types::{ValueKind, trino_can_coerce_scalar};

pub(crate) use novarocks_functions::{
    FunctionResolutionError as ResolveError, ResolvedFunctionSignature as ResolvedScalarFunction,
};

/// Evaluation stability of a scalar function call.
///
/// This is SQL semantic metadata, not an optimizer-local policy.  It is
/// intentionally carried by the immutable function catalog so that analysis,
/// lambda validation, CSE, predicate derivation, and aggregate pushdown make
/// the same decision.
pub(crate) use novarocks_functions::FunctionVolatility;

pub(crate) const ASSERT_TRUE_ID: &str = "builtin.scalar/assert_true/v1";

pub(crate) fn bind_assert_true(
    catalog: &dyn crate::compiler::SqlFunctionCatalog,
    arguments: &[FunctionArgument],
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<ResolvedFunctionBinding, FunctionBindingError> {
    let function = novarocks_functions::FunctionId::try_new(ASSERT_TRUE_ID)
        .expect("frozen assertion identity");
    catalog.resolve_trusted_scalar_binding(
        &function,
        FunctionBindingRequest {
            expected_result_type: None,
            arguments,
            logical_argument_count: arguments.len(),
        },
        control,
    )
}

#[cfg(test)]
fn declared_output_logical_type(
    result: &FunctionValueType,
) -> Option<novarocks_catalog_types::schema::SqlType> {
    use novarocks_catalog_types::schema::SqlType as S;
    use novarocks_scalar_types::ValueLogicalType as V;
    match result.logical_type() {
        V::Object => Some(S::Object),
        V::Percentile => Some(S::Percentile),
        V::Uuid => Some(S::Uuid),
        domain => crate::analyzer::sql_logical_projection(domain),
    }
}

#[cfg(test)]
pub(crate) fn scalar_output_logical_type(
    binding: &ResolvedFunctionBinding,
) -> Option<novarocks_catalog_types::schema::SqlType> {
    if binding.kind != FunctionKind::Scalar {
        return None;
    }
    let FunctionResultType::Scalar(result) = &binding.selected.result_type else {
        return None;
    };
    declared_output_logical_type(result)
}

pub(crate) fn aggregate_result_type(binding: &ResolvedFunctionBinding) -> &FunctionValueType {
    match &binding.selected.result_type {
        FunctionResultType::Scalar(result) => result,
        FunctionResultType::Relation(_) => {
            unreachable!("aggregate binding cannot produce a relation")
        }
    }
}

pub(crate) fn aggregate_selection(
    binding: &ResolvedFunctionBinding,
) -> &novarocks_functions::AggregateBindingSelection {
    binding
        .selected
        .aggregate
        .as_ref()
        .expect("aggregate binding must carry intermediate state")
}

impl crate::compiler::SqlFunctionCatalog for EngineFunctionCatalog {
    fn snapshot(&self) -> Arc<dyn crate::compiler::SqlFunctionCatalog> {
        Arc::new(self.clone())
    }

    fn name_diagnostic(&self, name: &str) -> Option<&novarocks_functions::NameDiagnostic> {
        EngineFunctionCatalog::name_diagnostic(self, name)
    }

    fn session_scalar(&self, name: &str) -> Option<&novarocks_functions::SessionScalar> {
        EngineFunctionCatalog::session_scalar(self, name)
    }

    fn scalar_time_dependencies(
        &self,
        binding: &ResolvedFunctionBinding,
    ) -> &[novarocks_scalar_types::SemanticParameterKey] {
        self.definition_by_id(&binding.function_id)
            .and_then(|definition| definition.binding_declaration())
            .and_then(|declaration| {
                declaration
                    .effect_declaration(&binding.selected.overload)
                    .ok()
            })
            .map_or(&[], |effects| effects.environment_dependencies.as_ref())
    }

    fn select_exact_overload_observed(
        &self,
        function: &novarocks_functions::FunctionId,
        kind: novarocks_functions::FunctionKind,
        overload: &novarocks_functions::FunctionOverloadId,
        request: novarocks_functions::FunctionBindingRequest<'_>,
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<
        Arc<novarocks_functions::FunctionBindingSelection>,
        novarocks_functions::FunctionBindingError,
    > {
        EngineFunctionCatalog::select_exact_overload_observed(
            self, function, kind, overload, request, control,
        )
    }

    fn pure_overload_declaration_observed<'a>(
        &'a self,
        function_id: &novarocks_functions::FunctionId,
        kind: novarocks_functions::FunctionKind,
        overload: &novarocks_functions::FunctionOverloadId,
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<
        novarocks_functions::PureOverloadDeclaration<'a>,
        novarocks_functions::FunctionSpecializationFailure,
    > {
        EngineFunctionCatalog::pure_overload_declaration_observed(
            self,
            function_id,
            kind,
            overload,
            control,
        )
    }

    fn prepare_fresh_selected(
        &self,
        input: novarocks_functions::CallEffectInput<'_>,
        selected: Arc<novarocks_functions::FunctionBindingSelection>,
        options: novarocks_functions::PureCallPreparation,
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<
        novarocks_functions::PureCallSpecialization,
        novarocks_functions::FunctionSpecializationFailure,
    > {
        EngineFunctionCatalog::prepare_fresh_selected(self, input, selected, options, control)
    }

    fn resolve_scalar_signature(
        &self,
        name: &str,
        arg_types: &[DataType],
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<ResolvedScalarFunction, ResolveError> {
        let mut work = novarocks_scalar_types::CompileCheckpoints::try_new(
            control,
            novarocks_scalar_types::CompilePhase::FunctionSpecialization,
        )?;
        let result = (|| {
            if let Some(scalar) = self.session_scalar(name) {
                return Ok(ResolvedScalarFunction {
                    return_type: scalar.bind(arg_types.len())?.data_type().clone(),
                    argument_types: vec![],
                });
            }
            if arg_types.len() > novarocks_functions::MAX_CALL_EFFECT_ARGUMENTS {
                return Err(novarocks_scalar_types::CompileControlError::ResourceExhausted.into());
            }
            let mut arguments = Vec::with_capacity(arg_types.len());
            for data_type in arg_types {
                work.step()?;
                arguments.push(FunctionArgument::Value {
                    value_type: FunctionValueType::new(data_type.clone(), true),
                    constant: None,
                });
            }
            work.flush()?;
            let bound = self
                .resolve_bound_user(
                    name,
                    FunctionKind::Scalar,
                    FunctionBindingRequest {
                        expected_result_type: None,
                        arguments: &arguments,
                        logical_argument_count: arguments.len(),
                    },
                    control,
                )
                .map_err(|error| match error {
                    FunctionBindingError::Control(error) => ResolveError::Control(error),
                    FunctionBindingError::UnknownFunction => ResolveError::UnknownFunction,
                    FunctionBindingError::HiddenFunction => ResolveError::HiddenFunction,
                    FunctionBindingError::NoMatchingOverload => ResolveError::NoMatchingSignature {
                        candidates: self
                            .definition(name, FunctionKind::Scalar)
                            .map(|definition| definition.canonical_signatures().len())
                            .unwrap_or_default(),
                    },
                    other => ResolveError::BadSignature(other.to_string()),
                })?;
            let FunctionResultType::Scalar(result) = bound.selected.result_type else {
                return Err(ResolveError::BadSignature(
                    "scalar function selected a relation result".into(),
                ));
            };
            let argument_types = bound
                .selected
                .argument_types
                .iter()
                .map(|argument| {
                    work.step()?;
                    match argument {
                        FunctionArgumentType::Value(value) => Ok(value.data_type().clone()),
                        FunctionArgumentType::Lambda { .. } => Err(ResolveError::BadSignature(
                            "legacy scalar signature cannot represent a lambda argument".into(),
                        )),
                        FunctionArgumentType::CandidateGroup { .. } => {
                            Err(ResolveError::BadSignature(
                                "legacy scalar signature cannot represent a candidate group".into(),
                            ))
                        }
                    }
                })
                .collect::<Result<Vec<_>, _>>()?;
            Ok(ResolvedScalarFunction {
                return_type: result.data_type().clone(),
                argument_types,
            })
        })();
        if matches!(result, Err(ResolveError::Control(_))) {
            return result;
        }
        work.finish()?;
        result
    }

    fn recognizes_scalar_name(
        &self,
        name: &str,
        _arg_types: &[DataType],
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<bool, ResolveError> {
        let mut work = novarocks_scalar_types::CompileCheckpoints::try_new(
            control,
            novarocks_scalar_types::CompilePhase::FunctionSpecialization,
        )?;
        let known = self.session_scalar(name).is_some()
            || self.definition(name, FunctionKind::Scalar).is_some();
        work.step()?;
        work.finish()?;
        Ok(known)
    }

    fn resolve_scalar_binding(
        &self,
        name: &str,
        arguments: &[FunctionArgument],
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<ResolvedFunctionBinding, FunctionBindingError> {
        self.resolve_bound_user(
            name,
            FunctionKind::Scalar,
            FunctionBindingRequest {
                expected_result_type: None,
                arguments,
                logical_argument_count: arguments.len(),
            },
            control,
        )
    }

    fn begin_higher_order_binding(
        &self,
        name: &str,
        ordinary_ordinal: usize,
        ordinary: &FunctionArgument,
        lambda_ordinal: usize,
        lambda_arity: usize,
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<HigherOrderBindingCandidate, FunctionBindingError> {
        EngineFunctionCatalog::begin_higher_order_binding(
            self,
            name,
            ordinary_ordinal,
            ordinary,
            lambda_ordinal,
            lambda_arity,
            control,
        )
    }

    fn finish_higher_order_binding(
        &self,
        candidate: &HigherOrderBindingCandidate,
        request: FunctionBindingRequest<'_>,
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<ResolvedFunctionBinding, FunctionBindingError> {
        EngineFunctionCatalog::finish_higher_order_binding(self, candidate, request, control)
    }

    fn resolve_scalar_operator_binding(
        &self,
        operator: novarocks_scalar_types::OperatorFunction,
        request: FunctionBindingRequest<'_>,
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<ResolvedFunctionBinding, FunctionBindingError> {
        self.resolve_trusted_scalar_binding(&operator.function_id(), request, control)
    }

    fn resolve_trusted_scalar_binding(
        &self,
        function: &novarocks_functions::FunctionId,
        request: FunctionBindingRequest<'_>,
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<ResolvedFunctionBinding, FunctionBindingError> {
        self.resolve_bound_trusted_by_id(function, FunctionKind::Scalar, request, control)
    }

    fn finish_scalar_binding(
        &self,
        function: &novarocks_functions::FunctionId,
        overload: &novarocks_functions::FunctionOverloadId,
        request: FunctionBindingRequest<'_>,
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<ResolvedFunctionBinding, FunctionBindingError> {
        self.resolve_bound_trusted_at_overload(
            function,
            FunctionKind::Scalar,
            overload,
            request,
            control,
        )
    }

    fn resolve_scalar_binding_with_expected_result(
        &self,
        name: &str,
        arguments: &[FunctionArgument],
        expected: &FunctionValueType,
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<ResolvedFunctionBinding, FunctionBindingError> {
        self.resolve_bound_user(
            name,
            FunctionKind::Scalar,
            FunctionBindingRequest {
                arguments,
                logical_argument_count: arguments.len(),
                expected_result_type: Some(expected),
            },
            control,
        )
    }

    fn resolve_array_common_coercion_binding(
        &self,
        argument: &FunctionArgument,
        target: &FunctionValueType,
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<ResolvedFunctionBinding, FunctionBindingError> {
        novarocks_functions::value_conversion::resolve_array_common_coercion_binding(
            self, argument, target, control,
        )
    }

    fn resolve_value_conversion_binding(
        &self,
        argument: &FunctionArgument,
        target: &FunctionValueType,
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<ResolvedFunctionBinding, FunctionBindingError> {
        self.resolve_bound_trusted(
            novarocks_functions::value_conversion::VALUE_CONVERSION_NAME,
            FunctionKind::Scalar,
            FunctionBindingRequest {
                arguments: std::slice::from_ref(argument),
                logical_argument_count: 1,
                expected_result_type: Some(target),
            },
            control,
        )
    }

    fn resolve_json_canonical_key_binding(
        &self,
        argument: &FunctionArgument,
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<ResolvedFunctionBinding, FunctionBindingError> {
        self.resolve_bound_trusted(
            novarocks_functions::json_canonical::FUNCTION_NAME,
            FunctionKind::Scalar,
            FunctionBindingRequest {
                arguments: std::slice::from_ref(argument),
                logical_argument_count: 1,
                expected_result_type: None,
            },
            control,
        )
    }

    fn resolve_json_canonical_key_view_binding(
        &self,
        argument: &FunctionArgument,
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<ResolvedFunctionBinding, FunctionBindingError> {
        self.resolve_bound_trusted(
            novarocks_functions::json_canonical::VIEW_FUNCTION_NAME,
            FunctionKind::Scalar,
            FunctionBindingRequest {
                arguments: std::slice::from_ref(argument),
                logical_argument_count: 1,
                expected_result_type: None,
            },
            control,
        )
    }

    fn resolve_window_binding(
        &self,
        name: &str,
        arguments: &[FunctionArgument],
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<ResolvedFunctionBinding, FunctionBindingError> {
        self.resolve_window_syntax_binding(
            name,
            FunctionBindingRequest {
                expected_result_type: None,
                arguments,
                logical_argument_count: arguments.len(),
            },
            control,
        )
    }

    fn resolve_table_binding(
        &self,
        name: &str,
        arguments: &[FunctionArgument],
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<ResolvedFunctionBinding, FunctionBindingError> {
        self.resolve_bound_user(
            name,
            FunctionKind::Table,
            FunctionBindingRequest {
                expected_result_type: None,
                arguments,
                logical_argument_count: arguments.len(),
            },
            control,
        )
    }

    fn contains_aggregate(&self, name: &str) -> bool {
        self.definition(name, FunctionKind::Aggregate)
            .is_some_and(|definition| definition.visibility() == FunctionVisibility::Public)
    }

    fn contains_window(&self, name: &str) -> bool {
        self.definition(name, FunctionKind::Window)
            .is_some_and(|definition| definition.visibility() == FunctionVisibility::Public)
    }

    fn resolve_distinct_aggregate(
        &self,
        name: &str,
        request: FunctionBindingRequest<'_>,
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<ResolvedFunctionBinding, FunctionBindingError> {
        check_sql_aggregate_domain(self, name, request.arguments)?;
        EngineFunctionCatalog::resolve_distinct_aggregate(self, name, request, control)
    }

    fn resolve_aggregate_binding(
        &self,
        name: &str,
        logical_argument_count: usize,
        arguments: &[FunctionArgument],
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<ResolvedFunctionBinding, FunctionBindingError> {
        check_sql_aggregate_domain(self, name, arguments)?;
        self.resolve_bound_user(
            name,
            FunctionKind::Aggregate,
            FunctionBindingRequest {
                expected_result_type: None,
                arguments,
                logical_argument_count,
            },
            control,
        )
    }

    fn resolve_aggregate_binding_trusted(
        &self,
        name: &str,
        logical_argument_count: usize,
        arguments: &[FunctionArgument],
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<ResolvedFunctionBinding, FunctionBindingError> {
        self.resolve_bound_trusted(
            name,
            FunctionKind::Aggregate,
            FunctionBindingRequest {
                expected_result_type: None,
                arguments,
                logical_argument_count,
            },
            control,
        )
    }

    fn resolve_aggregate_signature(
        &self,
        name: &str,
        arg_types: &[DataType],
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<ResolvedAggregateSignature, FunctionResolutionError> {
        resolve_bound_aggregate(self, name, arg_types, arg_types, false, control)
    }

    fn resolve_aggregate_update_signature(
        &self,
        name: &str,
        logical_arg_types: &[DataType],
        update_arg_types: &[DataType],
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<ResolvedAggregateSignature, FunctionResolutionError> {
        resolve_bound_aggregate(
            self,
            name,
            logical_arg_types,
            update_arg_types,
            false,
            control,
        )
    }

    fn resolve_aggregate_trusted(
        &self,
        name: &str,
        arg_types: &[DataType],
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<ResolvedAggregateSignature, FunctionResolutionError> {
        resolve_bound_aggregate(self, name, arg_types, arg_types, true, control)
    }

    fn volatility(&self, name: &str) -> FunctionVolatility {
        if self.session_scalar(name).is_some() {
            return FunctionVolatility::Stable;
        }
        self.definition(name, FunctionKind::Scalar)
            .or_else(|| self.definition(name, FunctionKind::Window))
            .map(FunctionDefinition::volatility)
            .unwrap_or_default()
    }
}

pub(crate) fn resolve_sql_aggregate_binding(
    catalog: &dyn crate::compiler::SqlFunctionCatalog,
    name: &str,
    args: &[crate::analysis::TypedExpr],
    order_by: &[crate::analysis::SortItem],
    trusted: bool,
    constant_policy: novarocks_functions::ConstantValidation,
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<ResolvedFunctionBinding, FunctionBindingError> {
    bind_aggregate_arguments(args, order_by, constant_policy, control, |request| {
        if trusted {
            catalog.resolve_aggregate_binding_trusted(
                name,
                request.logical_argument_count,
                request.arguments,
                control,
            )
        } else {
            catalog.resolve_aggregate_binding(
                name,
                request.logical_argument_count,
                request.arguments,
                control,
            )
        }
    })
}

// A single declared input domain applies before deriving the internal carrier.
// The public declaration also owns this check for its DISTINCT dependency.
fn check_sql_aggregate_domain(
    catalog: &EngineFunctionCatalog,
    name: &str,
    arguments: &[FunctionArgument],
) -> Result<(), FunctionBindingError> {
    use novarocks_functions::AggregateSemantics::*;
    let Some(declaration) = catalog
        .definition(name, FunctionKind::Aggregate)
        .filter(|definition| definition.visibility() == FunctionVisibility::Public)
        .and_then(FunctionDefinition::binding_declaration)
    else {
        return Ok(());
    };
    let [single] = declaration.overloads() else {
        return Ok(());
    };
    match declaration.aggregate_semantics(&single.identity) {
        Some(Sum | Average) => require_sql_aggregate_input(arguments, DataType::Float64),
        Some(And | Or | CountIf) => require_sql_aggregate_input(arguments, DataType::Boolean),
        _ => Ok(()),
    }
}

// Derived aggregate metadata can describe internal carriers. Public argument
// matching still requires the original SQL value to belong to the input domain.
fn require_sql_aggregate_input(
    arguments: &[FunctionArgument],
    domain: DataType,
) -> Result<(), FunctionBindingError> {
    if let Some(FunctionArgument::Value { value_type, .. }) = arguments.first()
        && !trino_can_coerce_scalar(value_type.value_type().kind(), &ValueKind::Scalar(domain))
    {
        return Err(FunctionBindingError::NoMatchingOverload);
    }
    Ok(())
}

/// Select the original logical call before inspecting function ORDER BY.
pub(crate) fn select_sql_aggregate(
    catalog: &dyn crate::compiler::SqlFunctionCatalog,
    name: &str,
    distinct: bool,
    window: bool,
    request: FunctionBindingRequest<'_>,
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<ResolvedFunctionBinding, FunctionBindingError> {
    if distinct && !window {
        catalog.resolve_distinct_aggregate(name, request, control)
    } else {
        catalog.resolve_aggregate_binding(
            name,
            request.logical_argument_count,
            request.arguments,
            control,
        )
    }
}

/// Appended update channels must satisfy the selected overload. They cannot
/// change the SQL argument count or trigger a new name lookup.
pub(crate) fn finish_sql_aggregate(
    catalog: &dyn crate::compiler::SqlFunctionCatalog,
    mut binding: ResolvedFunctionBinding,
    distinct: bool,
    window: bool,
    arguments: &[FunctionArgument],
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<ResolvedFunctionBinding, FunctionBindingError> {
    use novarocks_functions::PureCallLifecycle;
    let ordered = arguments.len() > binding.logical_argument_count;
    if ordered {
        let selected = catalog
            .select_exact_overload_observed(
                &binding.function_id,
                binding.kind,
                &binding.selected.overload,
                FunctionBindingRequest {
                    arguments,
                    logical_argument_count: binding.logical_argument_count,
                    expected_result_type: None,
                },
                control,
            )
            .map_err(|error| match error {
                FunctionBindingError::NoMatchingOverload if window => {
                    FunctionBindingError::UnavailableImplementation(
                        binding.selected.overload.clone(),
                    )
                }
                error => error,
            })?;
        binding.selected = Arc::unwrap_or_clone(selected);
    }
    let lifecycle = if window {
        PureCallLifecycle::AggregateWindow { distinct, ordered }
    } else {
        PureCallLifecycle::AggregateModifiers { distinct, ordered }
    };
    catalog.admit_call_lifecycle_observed(&binding, arguments, lifecycle, control)?;
    Ok(binding)
}

fn bind_aggregate_arguments(
    args: &[crate::analysis::TypedExpr],
    order_by: &[crate::analysis::SortItem],
    constant_policy: novarocks_functions::ConstantValidation,
    control: &dyn novarocks_scalar_types::PureCompileControl,
    bind: impl FnOnce(
        FunctionBindingRequest<'_>,
    ) -> Result<ResolvedFunctionBinding, FunctionBindingError>,
) -> Result<ResolvedFunctionBinding, FunctionBindingError> {
    let mut arguments = Vec::new();
    extend_aggregate_arguments(
        &mut arguments,
        args.iter().chain(order_by.iter().map(|item| &item.expr)),
        constant_policy,
        control,
    )?;
    bind(FunctionBindingRequest {
        expected_result_type: None,
        logical_argument_count: args.len(),
        arguments: &arguments,
    })
}

pub(crate) fn extend_aggregate_arguments<'a>(
    arguments: &mut Vec<FunctionArgument>,
    sources: impl Iterator<Item = &'a crate::analysis::TypedExpr>,
    constant_policy: novarocks_functions::ConstantValidation,
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<(), FunctionBindingError> {
    let mut work = novarocks_scalar_types::CompileCheckpoints::try_new(
        control,
        novarocks_scalar_types::CompilePhase::FunctionSpecialization,
    )?;
    let result = (|| {
        for argument in sources {
            if arguments.len() >= novarocks_functions::MAX_CALL_EFFECT_ARGUMENTS {
                return Err(novarocks_scalar_types::CompileControlError::ResourceExhausted.into());
            }
            work.step()?;
            work.flush()?;
            arguments.push(crate::analysis::function_argument(
                argument,
                constant_policy,
                work.control(),
            )?);
            work.flush()?;
        }
        Ok(())
    })();
    if matches!(result, Err(FunctionBindingError::Control(_))) {
        return result;
    }
    work.finish()?;
    result
}

#[cfg(test)]
pub(crate) fn builtin_function_volatility(name: &str) -> FunctionVolatility {
    builtin_sql_function_catalog().volatility(name)
}

#[cfg(test)]
pub fn builtin_sql_function_catalog() -> &'static dyn crate::compiler::SqlFunctionCatalog {
    builtin_engine_function_catalog()
}

#[cfg(test)]
pub(crate) fn test_function_catalog_snapshot() -> Arc<dyn crate::compiler::SqlFunctionCatalog> {
    builtin_sql_function_catalog().snapshot()
}

#[cfg(test)]
pub(crate) fn test_resolved_aggregate(
    name: &str,
    argument_types: &[DataType],
    distinct: bool,
) -> crate::binding::SqlFunctionBinding {
    let name = name.to_ascii_lowercase();
    let control = crate::compiler::SqlCompileControl::unbounded();
    let arguments = argument_types
        .iter()
        .cloned()
        .map(|data_type| FunctionArgument::Value {
            value_type: FunctionValueType::new(data_type, true),
            constant: None,
        })
        .collect::<Vec<_>>();
    let request = FunctionBindingRequest {
        expected_result_type: None,
        arguments: &arguments,
        logical_argument_count: arguments.len(),
    };
    let catalog = builtin_engine_function_catalog();
    let exact = if distinct {
        catalog.resolve_distinct_aggregate(&name, request, &control)
    } else {
        catalog.resolve_bound_trusted(&name, FunctionKind::Aggregate, request, &control)
    }
    .unwrap_or_else(|error| panic!("test aggregate `{name}` must resolve exactly: {error}"));
    crate::binding::SqlFunctionBinding::from_test(
        exact,
        novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
    )
}

#[cfg(test)]
struct TestExactAggregateBindingResolver {
    overloads: Box<[AggregateOverloadMetadata]>,
}

#[cfg(test)]
impl TestExactAggregateBindingResolver {
    fn resolve_exact(
        &self,
        request: FunctionBindingRequest<'_>,
    ) -> Result<FunctionBindingSelection, FunctionBindingError> {
        if request.logical_argument_count != request.arguments.len() {
            return Err(FunctionBindingError::NoMatchingOverload);
        }
        let argument_types = request
            .arguments
            .iter()
            .map(|argument| match argument {
                FunctionArgument::Value { value_type, .. } => Ok(value_type.data_type().clone()),
                FunctionArgument::Lambda { .. } | FunctionArgument::CandidateGroup { .. } => {
                    Err(FunctionBindingError::NoMatchingOverload)
                }
            })
            .collect::<Result<Vec<_>, _>>()?;
        let overload = self
            .overloads
            .iter()
            .find(|overload| overload.argument_types.as_ref() == argument_types.as_slice())
            .ok_or(FunctionBindingError::NoMatchingOverload)?;
        self.selection(request, overload)
    }

    fn selection(
        &self,
        request: FunctionBindingRequest<'_>,
        overload: &AggregateOverloadMetadata,
    ) -> Result<FunctionBindingSelection, FunctionBindingError> {
        Ok(FunctionBindingSelection {
            overload: FunctionOverloadId::try_new(overload.identity.as_str())
                .map_err(|error| FunctionBindingError::InvalidBinding(error.to_string().into()))?,
            argument_types: novarocks_scalar_types::TypedFactSlice::from_pure_boxed(
                request
                    .arguments
                    .iter()
                    .map(FunctionArgument::argument_type)
                    .collect::<Vec<_>>()
                    .into_boxed_slice(),
            ),
            result_type: FunctionResultType::Scalar(FunctionValueType::new(
                overload.output_type.clone(),
                true,
            )),
            aggregate: Some(novarocks_functions::AggregateBindingSelection {
                state_argument_contract:
                    novarocks_scalar_types::AggregateStateArgumentContract::ExactSignature,
                intermediate_type: FunctionValueType::new(overload.intermediate_type.clone(), true),
                state_format: overload.state_format.clone(),
            }),
        })
    }
}

#[cfg(test)]
impl FunctionBindingResolver for TestExactAggregateBindingResolver {
    fn resolve(
        &self,
        request: FunctionBindingRequest<'_>,
        _control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<FunctionBindingSelection, FunctionBindingError> {
        self.resolve_exact(request)
    }

    fn select_at_overload_observed(
        &self,
        supplied: &FunctionOverloadId,
        request: FunctionBindingRequest<'_>,
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<FunctionBindingSelection, FunctionBindingError> {
        use novarocks_scalar_types::{CompileCheckpoints, CompilePhase};
        let mut work = CompileCheckpoints::try_new(control, CompilePhase::FunctionSpecialization)?;
        let result = (|| {
            let mut exact = None;
            for overload in &self.overloads {
                let matches = overload.identity.as_str() == supplied.as_str();
                work.step()?;
                if matches {
                    exact = Some(overload);
                    break;
                }
            }
            let overload = exact.ok_or(FunctionBindingError::NoMatchingOverload)?;
            let same_arity = request.logical_argument_count == request.arguments.len()
                && request.arguments.len() == overload.argument_types.len();
            work.step()?;
            if !same_arity {
                return Err(FunctionBindingError::NoMatchingOverload);
            }
            for (argument, expected) in request.arguments.iter().zip(&overload.argument_types) {
                let FunctionArgument::Value { value_type, .. } = argument else {
                    return Err(FunctionBindingError::NoMatchingOverload);
                };
                let exact = novarocks_scalar_types::arrow_data_types_exact_observed(
                    value_type.data_type(),
                    expected,
                    || work.step().map_err(FunctionBindingError::from),
                )?;
                if !exact {
                    return Err(FunctionBindingError::NoMatchingOverload);
                }
            }
            work.flush()?;
            let selected = self.selection(request, overload);
            work.step()?;
            selected
        })();
        if matches!(&result, Err(FunctionBindingError::Control(_))) {
            return result;
        }
        work.finish()?;
        result
    }

    fn validate_selected(
        &self,
        selected: &FunctionBindingSelection,
        request: FunctionBindingRequest<'_>,
        _control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<(), FunctionBindingError> {
        if &self.select_at_overload_observed(&selected.overload, request, _control)? == selected {
            Ok(())
        } else {
            Err(FunctionBindingError::InvalidBinding(
                "selected test aggregate binding differs from its exact declaration".into(),
            ))
        }
    }
}

/// ANALYZE planning fixtures need a genuinely installed Binary-state/Binary-output
/// aggregate. Reuse the existing typed Theta CPU owner and its complete effects,
/// overloads and state contract; a metadata-only synthetic blob is not executable.
/// This helper is test-only and adds no registration to the product catalogue.
#[cfg(test)]
pub(crate) fn test_installed_blob_aggregate_catalog() -> EngineFunctionCatalog {
    let mut builder = EngineFunctionCatalogBuilder::new();
    builder
        .register(
            novarocks_iceberg_functions::iceberg_theta_pure_definition()
                .expect("installed test aggregate owner"),
        )
        .expect("register installed test aggregate");
    builder.seal_bound().expect("test aggregate catalogue")
}

#[cfg(test)]
pub(crate) fn test_installed_blob_aggregate_seal()
-> Arc<novarocks_functions::PureEngineFunctionCatalog> {
    let builtin = novarocks_builtin_functions::testkit::shared_installed_builtin_owner_catalogue();
    let builtin = builtin.metadata();
    let theta = test_installed_blob_aggregate_catalog();
    let mut builder = EngineFunctionCatalogBuilder::new();
    for definition in builtin.definitions().iter().chain(theta.definitions()) {
        builder.register(definition.clone()).unwrap();
    }
    Arc::new(
        builder
            .seal_checked_pure(
                builtin
                    .checked_pure_installations()
                    .chain(theta.checked_pure_installations()),
            )
            .unwrap(),
    )
}

/// Build a test-only catalog whose custom aggregate has the same exact,
/// identity-bearing contract required from production contributors.
#[cfg(test)]
pub(crate) fn test_exact_aggregate_catalog(
    name: &str,
    visibility: FunctionVisibility,
    overloads: impl IntoIterator<Item = AggregateOverloadMetadata>,
) -> EngineFunctionCatalog {
    let overloads = overloads.into_iter().collect::<Vec<_>>();
    let declaration = FunctionBindingDeclaration::try_new(
        FunctionId::try_new(format!("test.aggregate/{name}/v1"))
            .expect("test aggregate function identity"),
        FunctionKind::Aggregate,
        overloads
            .iter()
            .map(|overload| FunctionOverloadDeclaration {
                effects: None,
                semantics: FunctionSemantics {
                    volatility: FunctionVolatility::Immutable,
                    argument_evaluation: FunctionArgumentEvaluation::Eager,
                    failure_behavior: FunctionFailureBehavior::Propagate,
                    intrinsic_row_error:
                        novarocks_scalar_types::FunctionIntrinsicRowError::NotRowEvaluated,
                },
                identity: FunctionOverloadId::try_new(overload.identity.as_str())
                    .expect("test aggregate overload identity"),
                argument_pattern: format!("exact:{}:arguments", overload.identity.as_str()).into(),
                result_pattern: format!("exact:{}:output", overload.identity.as_str()).into(),
                aggregate: Some(AggregateBindingDeclaration {
                    state_argument_contract:
                        novarocks_scalar_types::AggregateStateArgumentContract::ExactSignature,
                    intermediate_pattern: format!(
                        "exact:{}:intermediate",
                        overload.identity.as_str()
                    )
                    .into(),
                    state_format: overload.state_format.clone(),
                }),
            }),
    )
    .expect("test aggregate binding declaration");
    let overloads = overloads.into_boxed_slice();
    let definition = FunctionDefinition::try_new_bound_aggregate(
        name,
        visibility,
        declaration,
        Arc::new(TestExactAggregateBindingResolver {
            overloads: overloads.clone(),
        }),
        novarocks_functions::exact_aggregate_signature_contract(overloads.into_vec()),
    )
    .expect("test aggregate definition");
    let mut builder = EngineFunctionCatalogBuilder::new();
    builder
        .register(definition)
        .expect("register test aggregate");
    builder.seal_bound().expect("test aggregate catalog")
}

#[cfg(test)]
mod tests {
    use super::*;

    struct ShadowBindingResolver(FunctionBindingSelection);
    impl FunctionBindingResolver for ShadowBindingResolver {
        fn resolve(
            &self,
            _: FunctionBindingRequest<'_>,
            _control: &dyn novarocks_scalar_types::PureCompileControl,
        ) -> Result<FunctionBindingSelection, FunctionBindingError> {
            Ok(self.0.clone())
        }
        fn validate_selected(
            &self,
            selected: &FunctionBindingSelection,
            _: FunctionBindingRequest<'_>,
            _control: &dyn novarocks_scalar_types::PureCompileControl,
        ) -> Result<(), FunctionBindingError> {
            if selected == &self.0 {
                Ok(())
            } else {
                Err(FunctionBindingError::NoMatchingOverload)
            }
        }
    }

    fn value_argument(
        data_type: DataType,
        nullable: bool,
        constant: Option<novarocks_functions::ConstantValue>,
    ) -> FunctionArgument {
        FunctionArgument::Value {
            value_type: FunctionValueType::new(data_type, nullable),
            constant,
        }
    }

    fn test_utf8_constant(value: &str) -> novarocks_functions::ConstantValue {
        let ty = FunctionValueType::new(DataType::Utf8, false);
        novarocks_functions::ConstantValue::from_utf8(
            Arc::new(ty.try_to_field("literal").unwrap()),
            ty,
            value,
            crate::constant::test_constant_policy(),
            novarocks_scalar_types::CompilePhase::Validate,
            &crate::compiler::SqlCompileControl::unbounded(),
        )
        .unwrap()
    }

    fn test_i32_constant(value: i32) -> novarocks_functions::ConstantValue {
        let ty = FunctionValueType::new(DataType::Int32, false);
        novarocks_functions::ConstantValue::from_i32(
            Arc::new(ty.try_to_field("literal").unwrap()),
            ty,
            value,
            crate::constant::test_constant_policy(),
            novarocks_scalar_types::CompilePhase::Validate,
            &crate::compiler::SqlCompileControl::unbounded(),
        )
        .unwrap()
    }

    fn resolve_exact_scalar(
        catalog: &EngineFunctionCatalog,
        name: &str,
        arguments: &[FunctionArgument],
    ) -> ResolvedFunctionBinding {
        catalog
            .resolve_bound_user(
                name,
                FunctionKind::Scalar,
                FunctionBindingRequest {
                    expected_result_type: None,
                    arguments,
                    logical_argument_count: arguments.len(),
                },
                &crate::compiler::SqlCompileControl::unbounded(),
            )
            .unwrap_or_else(|error| panic!("{name} must bind exactly: {error}"))
    }

    fn scalar_result(binding: &ResolvedFunctionBinding) -> &FunctionValueType {
        let FunctionResultType::Scalar(result) = &binding.selected.result_type else {
            panic!("scalar binding must have a scalar result")
        };
        result
    }

    #[test]
    fn json_output_domain_uses_bound_result_not_shadowed_function_spelling() {
        let builtin = build_builtin_engine_function_catalog().unwrap();
        let args = [value_argument(DataType::Utf8, false, None)];
        let bound = resolve_exact_scalar(&builtin, "json_parse", &args);
        assert_eq!(
            scalar_output_logical_type(&bound),
            Some(novarocks_catalog_types::schema::SqlType::Json)
        );

        let overload = FunctionOverloadId::try_new("test.shadow.json_parse/0/v1").unwrap();
        let mut selection = bound.selected.clone();
        selection.overload = overload.clone();
        selection.result_type =
            FunctionResultType::Scalar(FunctionValueType::new(DataType::Utf8, false));
        let declaration = FunctionBindingDeclaration::try_new(
            FunctionId::try_new("test.shadow/json_parse/v1").unwrap(),
            FunctionKind::Scalar,
            [FunctionOverloadDeclaration {
                effects: None,
                semantics: bound.semantics,
                identity: overload,
                argument_pattern: "(varchar...)->varchar".into(),
                result_pattern: "varchar".into(),
                aggregate: None,
            }],
        )
        .unwrap();
        let mut builder = EngineFunctionCatalogBuilder::new();
        builder
            .register(
                FunctionDefinition::try_new_bound(
                    "json_parse",
                    FunctionVisibility::Public,
                    declaration,
                    Arc::new(ShadowBindingResolver(selection)),
                )
                .unwrap(),
            )
            .unwrap();
        let shadow = builder.seal().unwrap();
        let bound = resolve_exact_scalar(&shadow, "json_parse", &args);
        assert_eq!(scalar_result(&bound).data_type().clone(), DataType::Utf8);
        assert_eq!(scalar_output_logical_type(&bound), None);
    }

    #[test]
    fn builtin_snapshot_distinguishes_volatile_calls_and_frozen_statement_clocks() {
        use novarocks_functions::authoring::{
            ExactPattern, TEMPORAL_SYNTAX_NAME as FUNCTION_NAME, TemporalSyntax,
        };
        use novarocks_scalar_types::SemanticParameterKey as Key;

        let catalog = builtin_sql_function_catalog();
        for name in ["rand", "random", "uuid", "sleep"] {
            assert_eq!(
                catalog.volatility(name),
                FunctionVolatility::Volatile,
                "{name}"
            );
        }
        assert_eq!(catalog.volatility("lower"), FunctionVolatility::Immutable);

        let engine = builtin_engine_function_catalog();
        for (name, clock) in [
            ("now", None),
            ("current_date", None),
            (FUNCTION_NAME, Some(TemporalSyntax::CurrentDate)),
            (FUNCTION_NAME, Some(TemporalSyntax::CurrentTime)),
            (FUNCTION_NAME, Some(TemporalSyntax::CurrentTimestamp)),
            (FUNCTION_NAME, Some(TemporalSyntax::LocalTime)),
            (FUNCTION_NAME, Some(TemporalSyntax::LocalTimestamp)),
        ] {
            let declaration = engine
                .definition(name, FunctionKind::Scalar)
                .unwrap()
                .binding_declaration()
                .unwrap();
            let overload = if let Some(syntax) = clock {
                ExactPattern::Syntax(syntax).identity().unwrap()
            } else {
                assert_eq!(declaration.overloads().len(), 1);
                declaration.overloads()[0].identity.clone()
            };
            let effects = declaration.effect_declaration(&overload).unwrap();
            assert_eq!(
                effects.value_stability,
                FunctionVolatility::Immutable,
                "{overload:?}"
            );
            assert_eq!(
                effects.environment_dependencies.as_ref(),
                &[Key::StatementStartUtc, Key::TimeZone],
                "{overload:?}"
            );
        }
        for retired in ["curdate", "curtime"] {
            assert!(
                engine.definition(retired, FunctionKind::Scalar).is_none(),
                "{retired}"
            );
        }
    }

    #[test]
    fn sqlx1_function_snapshot_resolves_registered_signature() {
        let resolved = builtin_sql_function_catalog()
            .resolve_scalar_signature(
                "lower",
                &[DataType::Utf8],
                &crate::compiler::SqlCompileControl::unbounded(),
            )
            .expect("registered function resolves through snapshot");
        assert_eq!(resolved.return_type, DataType::Utf8View);
    }

    #[test]
    fn hidden_aggregate_is_rejected_by_sql_user_resolution() {
        let catalog = test_exact_aggregate_catalog(
            "$hidden_stat",
            FunctionVisibility::Hidden,
            [AggregateOverloadMetadata::try_new(
                "test/$hidden_stat/v1",
                [DataType::Int64],
                DataType::Int64,
                DataType::Int64,
                "test/$hidden_stat/state-v1",
            )
            .unwrap()],
        );
        assert!(!crate::compiler::SqlFunctionCatalog::contains_aggregate(
            &catalog,
            "$hidden_stat"
        ));
        assert_eq!(
            crate::compiler::SqlFunctionCatalog::resolve_aggregate_signature(
                &catalog,
                "$hidden_stat",
                &[DataType::Int64],
                &crate::compiler::SqlCompileControl::unbounded()
            ),
            Err(FunctionResolutionError::HiddenFunction)
        );
    }

    #[test]
    fn json_output_domain_uses_bound_identity_not_shadowed_function_spelling() {
        let builtin = build_builtin_engine_function_catalog().unwrap();
        let args = [value_argument(DataType::Utf8, false, None)];
        let bound = resolve_exact_scalar(&builtin, "json_parse", &args);
        assert_eq!(
            scalar_output_logical_type(&bound),
            Some(novarocks_catalog_types::schema::SqlType::Json)
        );

        let signatures = builtin
            .definition("json_parse", FunctionKind::Scalar)
            .unwrap()
            .binding_declaration()
            .unwrap()
            .overloads();
        let overloads = (0..signatures.len())
            .map(|index| {
                FunctionOverloadId::try_new(format!("test.shadow.json_parse/{index}/v1")).unwrap()
            })
            .collect::<Vec<_>>();
        let mut selection = bound.selected.clone();
        selection.overload = overloads[0].clone();
        selection.result_type =
            FunctionResultType::Scalar(FunctionValueType::new(DataType::Utf8, false));
        let declaration = FunctionBindingDeclaration::try_new(
            FunctionId::try_new("test.shadow/json_parse/v1").unwrap(),
            FunctionKind::Scalar,
            overloads
                .iter()
                .cloned()
                .zip(signatures)
                .map(|(identity, signature)| FunctionOverloadDeclaration {
                    effects: None,
                    semantics: bound.semantics,
                    identity,
                    argument_pattern: signature.argument_pattern.clone(),
                    result_pattern: signature.result_pattern.clone(),
                    aggregate: None,
                }),
        )
        .unwrap();
        let mut builder = EngineFunctionCatalogBuilder::new();
        builder
            .register(
                FunctionDefinition::try_new_bound(
                    "json_parse",
                    FunctionVisibility::Public,
                    declaration,
                    Arc::new(ShadowBindingResolver(selection)),
                )
                .unwrap(),
            )
            .unwrap();
        let shadow = builder.seal().unwrap();
        let bound = resolve_exact_scalar(&shadow, "json_parse", &args);
        assert_eq!(scalar_result(&bound).data_type().clone(), DataType::Utf8);
        assert_eq!(scalar_output_logical_type(&bound), None);
    }

    #[test]
    fn builtin_bundle_is_canonical_and_reproducible() {
        let first = build_builtin_engine_function_catalog().expect("first catalog");
        let second = build_builtin_engine_function_catalog().expect("second catalog");
        assert_eq!(first.digest(), second.digest());
        assert!(!first.definitions().is_empty());
        assert!(first.definitions().windows(2).all(|pair| {
            (pair[0].canonical_name(), pair[0].kind()) < (pair[1].canonical_name(), pair[1].kind())
        }));
    }

    #[test]
    fn exact_scalar_nullability_is_owned_by_the_binding() {
        let catalog = build_builtin_engine_function_catalog().expect("builtin catalog");
        let nonnull = [value_argument(DataType::Int64, false, None)];
        let nullable = [value_argument(DataType::Int64, true, None)];
        assert!(!scalar_result(&resolve_exact_scalar(&catalog, "abs", &nonnull)).nullable());
        assert!(scalar_result(&resolve_exact_scalar(&catalog, "abs", &nullable)).nullable());

        let coalesce = [
            value_argument(DataType::Int64, true, None),
            value_argument(DataType::Int64, false, None),
        ];
        assert!(!scalar_result(&resolve_exact_scalar(&catalog, "coalesce", &coalesce)).nullable());
        let all_nullable = [
            value_argument(DataType::Int64, true, None),
            value_argument(DataType::Int64, true, None),
        ];
        assert!(
            scalar_result(&resolve_exact_scalar(&catalog, "coalesce", &all_nullable)).nullable()
        );

        let count = catalog
            .resolve_bound_user(
                "count",
                FunctionKind::Aggregate,
                FunctionBindingRequest {
                    expected_result_type: None,
                    arguments: &nonnull,
                    logical_argument_count: 1,
                },
                &crate::compiler::SqlCompileControl::unbounded(),
            )
            .expect("count binding");
        let sum = catalog
            .resolve_bound_user(
                "sum",
                FunctionKind::Aggregate,
                FunctionBindingRequest {
                    expected_result_type: None,
                    arguments: &nonnull,
                    logical_argument_count: 1,
                },
                &crate::compiler::SqlCompileControl::unbounded(),
            )
            .expect("sum binding");
        assert!(!aggregate_result_type(&count).nullable());
        assert!(aggregate_result_type(&sum).nullable());
    }

    #[test]
    fn literal_dependent_dynamic_scalars_freeze_exact_result_shapes() {
        let catalog = build_builtin_engine_function_catalog().expect("builtin catalog");
        let named = [
            value_argument(DataType::Utf8, false, Some(test_utf8_constant("left"))),
            value_argument(DataType::Int64, false, None),
            value_argument(DataType::Utf8, false, Some(test_utf8_constant("right"))),
            value_argument(DataType::Boolean, true, None),
        ];
        let named = catalog
            .resolve_bound_trusted(
                "named_struct",
                FunctionKind::Scalar,
                FunctionBindingRequest {
                    expected_result_type: None,
                    arguments: &named,
                    logical_argument_count: named.len(),
                },
                &crate::compiler::SqlCompileControl::unbounded(),
            )
            .unwrap();
        let DataType::Struct(fields) = &scalar_result(&named).data_type() else {
            panic!("named_struct must bind a struct result")
        };
        assert_eq!(fields[0].name(), "left");
        assert_eq!(fields[0].data_type(), &DataType::Int64);
        assert_eq!(fields[1].name(), "right");
        assert_eq!(fields[1].data_type(), &DataType::Boolean);

        let rounded = resolve_exact_scalar(
            &catalog,
            "round",
            &[
                value_argument(DataType::Decimal128(18, 6), false, None),
                value_argument(DataType::Int32, false, Some(test_i32_constant(2))),
            ],
        );
        assert_eq!(
            scalar_result(&rounded).data_type().clone(),
            DataType::Decimal128(19, 6)
        );
    }

    #[test]
    fn exact_table_binding_freezes_unnest_relation_columns() {
        let catalog = build_builtin_engine_function_catalog().expect("builtin catalog");
        let list = DataType::List(Arc::new(arrow::datatypes::Field::new(
            "item",
            DataType::Int64,
            false,
        )));
        let arguments = [value_argument(list.clone(), false, None)];
        let binding = catalog
            .resolve_bound_user(
                "unnest",
                FunctionKind::Table,
                FunctionBindingRequest {
                    expected_result_type: None,
                    arguments: &arguments,
                    logical_argument_count: 1,
                },
                &crate::compiler::SqlCompileControl::unbounded(),
            )
            .expect("UNNEST binding");
        assert_eq!(binding.function_id.as_str(), "builtin.table/unnest/v1");
        assert_eq!(binding.kind, FunctionKind::Table);
        assert_eq!(
            binding.semantics.intrinsic_row_error,
            novarocks_scalar_types::FunctionIntrinsicRowError::NoRowError
        );
        catalog
            .validate_bound(
                &binding,
                FunctionBindingRequest {
                    expected_result_type: None,
                    arguments: &arguments,
                    logical_argument_count: 1,
                },
                &crate::compiler::SqlCompileControl::unbounded(),
            )
            .expect("exact installed table binding");
        assert_eq!(
            binding.selected.argument_types.as_ref(),
            &[FunctionArgumentType::Value(FunctionValueType::new(
                list, false
            ))]
        );
        assert_eq!(
            binding.selected.result_type,
            FunctionResultType::Relation(novarocks_scalar_types::TypedFactSlice::from_pure_boxed(
                vec![FunctionValueType::new(DataType::Int64, true)].into_boxed_slice()
            ))
        );
    }

    #[test]
    fn distinct_selection_preserves_logical_arity_and_ordered_channels() {
        use novarocks_functions::AggregateSemantics::*;
        let catalog = builtin_sql_function_catalog();
        let control = crate::compiler::SqlCompileControl::unbounded();
        let args = [
            value_argument(DataType::Int64, true, None),
            value_argument(DataType::Int64, true, None),
        ];
        let select = |name, arity| {
            select_sql_aggregate(
                catalog,
                name,
                true,
                false,
                FunctionBindingRequest {
                    arguments: &args[..arity],
                    logical_argument_count: arity,
                    expected_result_type: None,
                },
                &control,
            )
        };
        let one = select("count", 1).unwrap();
        let ordered = finish_sql_aggregate(catalog, one, true, false, &args, &control).unwrap();
        assert_eq!(ordered.aggregate_semantics(), Some(DistinctCount));
        assert_eq!(ordered.logical_argument_count, 1);
        assert_eq!(ordered.selected.argument_types.len(), 2);
        assert!(ordered.selected.aggregate.is_none());
        let pair = finish_sql_aggregate(
            catalog,
            select("count", 2).unwrap(),
            true,
            false,
            &args,
            &control,
        )
        .unwrap();
        assert_eq!(pair.logical_argument_count, 2);
        assert_eq!(pair.selected.argument_types.len(), 2);
        assert!(pair.selected.aggregate.is_some());
        assert_eq!(ordered.function_id, pair.function_id);
        assert_eq!(ordered.selected.overload, pair.selected.overload);
        assert_eq!(
            select("sum", 1).unwrap().aggregate_semantics(),
            Some(DistinctSum)
        );
        assert_eq!(
            select("avg", 1).unwrap().aggregate_semantics(),
            Some(DistinctAverage)
        );
        assert!(matches!(
            select("sum", 2),
            Err(FunctionBindingError::NoMatchingOverload)
        ));
    }

    #[test]
    fn aggregate_resolution_is_catalog_backed_and_exact() {
        let catalog = build_builtin_engine_function_catalog().expect("builtin catalog");
        let resolved = resolve_bound_aggregate(
            &catalog,
            "count",
            &[],
            &[],
            false,
            &crate::compiler::SqlCompileControl::unbounded(),
        )
        .expect("count star resolves");
        assert_eq!(
            resolved.overload.as_str(),
            "builtin.aggregate/count/()->i64 | (any)->i64"
        );
        assert!(resolved.argument_types.is_empty());
        assert_eq!(resolved.intermediate_type, DataType::Int64);
        assert_eq!(resolved.output_type, DataType::Int64);
        assert_eq!(resolved.state_format.as_str(), "novarocks/count/state-v1");
        assert!(matches!(
            resolve_bound_aggregate(
                &catalog,
                "map_agg",
                &[DataType::Int64],
                &[DataType::Int64],
                false,
                &crate::compiler::SqlCompileControl::unbounded(),
            ),
            Err(FunctionResolutionError::NoMatchingSignature { .. })
        ));
        assert_eq!(
            resolve_bound_aggregate(
                &catalog,
                "not_an_aggregate",
                &[],
                &[],
                false,
                &crate::compiler::SqlCompileControl::unbounded()
            ),
            Err(FunctionResolutionError::UnknownFunction)
        );

        let std_user = resolve_bound_aggregate(
            &catalog,
            "std",
            &[DataType::Int64],
            &[DataType::Int64],
            false,
            &crate::compiler::SqlCompileControl::unbounded(),
        );
        assert_eq!(std_user, Err(FunctionResolutionError::HiddenFunction));
        let std_trusted = resolve_bound_aggregate(
            &catalog,
            "std",
            &[DataType::Int64],
            &[DataType::Int64],
            true,
            &crate::compiler::SqlCompileControl::unbounded(),
        )
        .expect("std alias resolves for trusted planning");
        assert_eq!(
            std_trusted.overload.as_str(),
            "builtin.aggregate/std/(any)->derived"
        );
        assert_eq!(std_trusted.intermediate_type, DataType::Binary);
        assert_eq!(std_trusted.output_type, DataType::Float64);
        assert_eq!(std_trusted.state_format.as_str(), "novarocks/std/state-v1");
    }

    #[test]
    fn ordered_update_resolution_does_not_widen_logical_overloads() {
        let catalog = build_builtin_engine_function_catalog().expect("builtin catalog");
        assert!(matches!(
            resolve_bound_aggregate(
                &catalog,
                "array_agg",
                &[DataType::Utf8, DataType::Int64],
                &[DataType::Utf8, DataType::Int64],
                false,
                &crate::compiler::SqlCompileControl::unbounded(),
            ),
            Err(FunctionResolutionError::NoMatchingSignature { .. })
        ));

        let arguments =
            [DataType::Utf8, DataType::Int64].map(|data_type| FunctionArgument::Value {
                value_type: FunctionValueType::new(data_type, true),
                constant: None,
            });
        let resolved = catalog
            .resolve_bound_user(
                "array_agg",
                FunctionKind::Aggregate,
                FunctionBindingRequest {
                    logical_argument_count: 1,
                    arguments: &arguments,
                    expected_result_type: None,
                },
                &crate::compiler::SqlCompileControl::unbounded(),
            )
            .expect("selected array_agg overload accepts one physical ORDER BY channel");
        assert_eq!(
            resolved.selected.overload.as_str(),
            "builtin.aggregate/array_agg/(any)->derived"
        );
        assert_eq!(resolved.selected.argument_types.len(), 2);
        assert!(resolved.selected.aggregate.is_none());

        assert!(matches!(
            resolve_bound_aggregate(
                &catalog,
                "sum",
                &[DataType::Int64],
                &[DataType::Int64, DataType::Utf8],
                false,
                &crate::compiler::SqlCompileControl::unbounded(),
            ),
            Err(FunctionResolutionError::NoMatchingSignature { .. })
                | Err(FunctionResolutionError::BadSignature(_))
        ));
    }

    #[test]
    fn abs_exact_bindings_freeze_same_input_and_output_widths() {
        let catalog = build_builtin_engine_function_catalog().expect("builtin catalog");
        let control = crate::compiler::SqlCompileControl::unbounded();
        let negate = novarocks_scalar_types::OperatorFunction::Negation.function_id();
        for input in [
            DataType::Int8,
            DataType::Int16,
            DataType::Int32,
            DataType::Int64,
            DataType::Float32,
            DataType::Float64,
            DataType::Decimal128(18, 3),
        ] {
            for nullable in [false, true] {
                let input_type = FunctionValueType::new(input.clone(), nullable);
                let arguments = [FunctionArgument::Value {
                    value_type: input_type.clone(),
                    constant: None,
                }];
                let request = FunctionBindingRequest {
                    expected_result_type: None,
                    arguments: &arguments,
                    logical_argument_count: 1,
                };
                let binding = resolve_exact_scalar(&catalog, "abs", &arguments);
                assert_eq!(scalar_result(&binding), &input_type);
                assert_eq!(
                    binding.selected.argument_types.as_ref(),
                    &[FunctionArgumentType::Value(input_type.clone())]
                );
                catalog
                    .validate_bound(&binding, request, &control)
                    .expect("the frozen ABS profile must validate without changing the input type");

                let negation = catalog
                    .resolve_bound_trusted_by_id(&negate, FunctionKind::Scalar, request, &control)
                    .expect("the exact negation overload for this input");
                assert_eq!(scalar_result(&negation), &input_type);
            }
        }
    }

    #[test]
    fn abs_exact_binding_rejects_a_stale_promoted_integer_result() {
        let catalog = build_builtin_engine_function_catalog().expect("builtin catalog");
        for (input, retired_result) in [
            (
                DataType::Int8,
                FunctionValueType::new(DataType::Int16, true),
            ),
            (
                DataType::Int16,
                FunctionValueType::new(DataType::Int32, true),
            ),
            (
                DataType::Int32,
                FunctionValueType::new(DataType::Int64, true),
            ),
            (
                DataType::Int64,
                FunctionValueType::try_with_logical_type(
                    DataType::FixedSizeBinary(16),
                    true,
                    novarocks_scalar_types::ValueLogicalType::LargeInt,
                )
                .unwrap(),
            ),
        ] {
            let arguments = [value_argument(input, true, None)];
            let mut binding = resolve_exact_scalar(&catalog, "abs", &arguments);
            binding.selected.result_type = FunctionResultType::Scalar(retired_result);
            assert!(
                catalog
                    .validate_bound(
                        &binding,
                        FunctionBindingRequest {
                            expected_result_type: None,
                            arguments: &arguments,
                            logical_argument_count: 1,
                        },
                        &crate::compiler::SqlCompileControl::unbounded(),
                    )
                    .is_err(),
                "a stale promoted result must fail exact catalog validation before encoding"
            );
        }
    }

    #[test]
    fn selected_builtin_row_effects_follow_exact_implementation_contract() {
        use novarocks_scalar_types::FunctionIntrinsicRowError as Own;
        let catalog = build_builtin_engine_function_catalog().unwrap();
        for (name, arguments, expected) in [
            (
                "lower",
                vec![value_argument(DataType::Utf8, true, None)],
                Own::NoRowError,
            ),
            (
                "json_parse",
                vec![value_argument(DataType::Utf8, true, None)],
                Own::MayRaise,
            ),
            (
                "assert_true",
                vec![value_argument(DataType::Boolean, true, None)],
                Own::MayRaise,
            ),
            (
                "count_state_visible",
                vec![value_argument(DataType::Binary, false, None)],
                Own::MayRaise,
            ),
        ] {
            let bound = if name == "assert_true" {
                bind_assert_true(
                    &catalog,
                    &arguments,
                    &crate::compiler::SqlCompileControl::unbounded(),
                )
                .unwrap()
            } else {
                resolve_exact_scalar(&catalog, name, &arguments)
            };
            assert_eq!(bound.semantics.intrinsic_row_error, expected, "{name}");
            catalog
                .validate_bound(
                    &bound,
                    FunctionBindingRequest {
                        expected_result_type: None,
                        arguments: &arguments,
                        logical_argument_count: arguments.len(),
                    },
                    &crate::compiler::SqlCompileControl::unbounded(),
                )
                .unwrap();
        }
    }

    #[test]
    fn array_ordering_binding_closes_comparator_domain() {
        use arrow::datatypes::Field;
        use novarocks_scalar_types::{
            TemporalPrecision, TemporalType, ValueLayout, ValueTypeRef, ValueTypeStorageLifetime,
        };

        let catalog = build_builtin_engine_function_catalog().unwrap();
        let control = &crate::compiler::SqlCompileControl::unbounded();
        let list = |ty| DataType::List(Arc::new(Field::new_list_field(ty, true)));
        let row = |ty| DataType::Struct(vec![Field::new("x", ty, true)].into());
        let map = DataType::Map(
            Arc::new(Field::new(
                "entries",
                DataType::Struct(
                    vec![
                        Field::new("key", DataType::Int64, false),
                        Field::new("value", DataType::Int64, true),
                    ]
                    .into(),
                ),
                false,
            )),
            false,
        );
        for item in [map.clone(), row(list(map))] {
            let arguments = [value_argument(list(item), true, None)];
            let request = FunctionBindingRequest {
                expected_result_type: None,
                arguments: &arguments,
                logical_argument_count: 1,
            };
            for name in ["array_sort", "array_min", "array_max"] {
                assert!(
                    matches!(
                        catalog.resolve_bound_user(name, FunctionKind::Scalar, request, control),
                        Err(FunctionBindingError::NoMatchingOverload)
                    ),
                    "{name}"
                );
            }
        }

        let mut admitted = [
            DataType::Null,
            DataType::Int8,
            DataType::Date32,
            DataType::Decimal128(38, 2),
            DataType::Decimal256(60, 2),
            DataType::FixedSizeBinary(16),
            list(row(DataType::Int64)),
            row(list(DataType::Int64)),
        ]
        .map(|item| FunctionValueType::from_legacy_declared_projection(item, true))
        .to_vec();
        let temporal = TemporalType::TimestampWithTimeZone(TemporalPrecision::PICOSECONDS);
        let storage = ValueTypeStorageLifetime::pure();
        admitted.push(
            FunctionValueType::try_from_value(
                ValueTypeRef::try_new(ValueKind::Temporal(temporal), true, storage.clone())
                    .unwrap(),
                ValueLayout::try_new(&temporal.carrier(), storage).unwrap(),
            )
            .unwrap(),
        );
        for item in admitted {
            let storage = ValueTypeStorageLifetime::pure();
            let array = FunctionValueType::try_from_value(
                ValueTypeRef::try_new(
                    ValueKind::List(item.value_type().clone()),
                    true,
                    storage.clone(),
                )
                .unwrap(),
                ValueLayout::try_new(&list(item.data_type().clone()), storage).unwrap(),
            )
            .unwrap();
            let arguments = [FunctionArgument::Value {
                value_type: array.clone(),
                constant: None,
            }];
            for name in ["array_sort", "array_min", "array_max"] {
                let bound = resolve_exact_scalar(&catalog, name, &arguments);
                catalog
                    .validate_bound(
                        &bound,
                        FunctionBindingRequest {
                            expected_result_type: None,
                            arguments: &arguments,
                            logical_argument_count: 1,
                        },
                        control,
                    )
                    .unwrap();
                let expected = if name == "array_sort" { &array } else { &item };
                assert_eq!(scalar_result(&bound), expected, "{name}");
            }
        }
    }

    #[test]
    fn selected_collection_shapes_preserve_recursive_equality() {
        let catalog = build_builtin_engine_function_catalog().unwrap();
        let list = |ty| DataType::List(Arc::new(arrow::datatypes::Field::new("item", ty, true)));
        for name in [
            "contains",
            "array_position",
            "array_remove",
            "array_distinct",
        ] {
            let mut arguments = vec![value_argument(
                list(DataType::Decimal256(60, 2)),
                true,
                None,
            )];
            if name != "array_distinct" {
                arguments.push(value_argument(DataType::Decimal256(60, 2), true, None));
            }
            let bound = resolve_exact_scalar(&catalog, name, &arguments);
            catalog
                .validate_bound(
                    &bound,
                    FunctionBindingRequest {
                        expected_result_type: None,
                        arguments: &arguments,
                        logical_argument_count: arguments.len(),
                    },
                    &crate::compiler::SqlCompileControl::unbounded(),
                )
                .unwrap();
        }
        for name in ["contains", "array_position", "array_remove"] {
            let item = list(DataType::FixedSizeBinary(16));
            let arguments = [
                value_argument(list(item.clone()), true, None),
                value_argument(item, true, None),
            ];
            let bound = resolve_exact_scalar(&catalog, name, &arguments);
            catalog
                .validate_bound(
                    &bound,
                    FunctionBindingRequest {
                        expected_result_type: None,
                        arguments: &arguments,
                        logical_argument_count: 2,
                    },
                    &crate::compiler::SqlCompileControl::unbounded(),
                )
                .unwrap();
        }
        for (name, types) in [
            ("flatten", vec![list(DataType::Int64)]),
            ("repeat", vec![DataType::Int64]),
            ("zip", vec![]),
            ("zip", vec![DataType::Int64]),
            ("map_entries", vec![DataType::Int64]),
        ] {
            let arguments = types
                .into_iter()
                .map(|ty| value_argument(ty, true, None))
                .collect::<Vec<_>>();
            assert!(
                catalog
                    .resolve_bound_user(
                        name,
                        FunctionKind::Scalar,
                        FunctionBindingRequest {
                            expected_result_type: None,
                            arguments: &arguments,
                            logical_argument_count: arguments.len()
                        },
                        &crate::compiler::SqlCompileControl::unbounded(),
                    )
                    .is_err(),
                "{name}"
            );
        }
        let arguments = [
            value_argument(list(DataType::Date32), true, None),
            value_argument(list(DataType::Date32), true, None),
        ];
        let bound = resolve_exact_scalar(&catalog, "arrays_overlap", &arguments);
        assert_eq!(
            bound.semantics.intrinsic_row_error,
            novarocks_scalar_types::FunctionIntrinsicRowError::NoRowError
        );
    }

    #[test]
    fn selected_array_domain_is_checked_after_argument_widening() {
        let catalog = build_builtin_engine_function_catalog().unwrap();
        let list = |ty| DataType::List(Arc::new(arrow::datatypes::Field::new("item", ty, true)));
        for name in ["contains", "array_position", "array_remove"] {
            let arguments = [
                value_argument(list(DataType::Int64), true, None),
                value_argument(DataType::Decimal256(60, 2), true, None),
            ];
            assert!(
                catalog
                    .resolve_bound_user(
                        name,
                        FunctionKind::Scalar,
                        FunctionBindingRequest {
                            expected_result_type: None,
                            arguments: &arguments,
                            logical_argument_count: 2
                        },
                        &crate::compiler::SqlCompileControl::unbounded(),
                    )
                    .is_err(),
                "{name}"
            );
        }
    }

    #[test]
    fn selected_array_ordering_retains_null_only_and_empty_profiles() {
        let catalog = build_builtin_engine_function_catalog().unwrap();
        let list = |ty| DataType::List(Arc::new(arrow::datatypes::Field::new("item", ty, true)));
        for name in ["array_sort", "array_min", "array_max"] {
            let arguments = vec![value_argument(list(DataType::Null), true, None)];
            let bound = resolve_exact_scalar(&catalog, name, &arguments);
            catalog
                .validate_bound(
                    &bound,
                    FunctionBindingRequest {
                        expected_result_type: None,
                        arguments: &arguments,
                        logical_argument_count: arguments.len(),
                    },
                    &crate::compiler::SqlCompileControl::unbounded(),
                )
                .unwrap();
            assert_eq!(
                bound.semantics.intrinsic_row_error,
                novarocks_scalar_types::FunctionIntrinsicRowError::NoRowError
            );
        }
    }
}

#[cfg(test)]
mod overload_declaration_tests;
