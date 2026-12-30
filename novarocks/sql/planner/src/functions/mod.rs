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
//! in the function bundles. This adapter owns no second resolver.

pub(crate) use novarocks_functions::resolve_bound_aggregate;

use std::sync::Arc;

use arrow::datatypes::DataType;
use novarocks_functions::{
    EngineFunctionCatalog, FunctionArgument, FunctionArgumentType, FunctionBindingError,
    FunctionBindingRequest, FunctionDefinition, FunctionKind, FunctionResolutionError,
    FunctionResultType, FunctionValueType, FunctionVisibility, HigherOrderBindingCandidate,
    ResolvedAggregateSignature, ResolvedFunctionBinding,
};
#[cfg(test)]
use novarocks_functions::{
    EngineFunctionCatalogBuilder, FunctionBindingDeclaration, FunctionBindingResolver,
    FunctionBindingSelection, FunctionId, FunctionOverloadDeclaration, FunctionOverloadId,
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

pub(crate) const ASSERT_INSERT_ROW_ID: &str = "builtin.scalar/assert_insert_row/v1";
pub(crate) const ASSERT_SCALAR_SUBQUERY_ID: &str = "builtin.scalar/assert_scalar_subquery/v1";
pub(crate) fn is_assertion(id: &str) -> bool {
    matches!(
        id,
        ASSERT_TRUE_ID | ASSERT_INSERT_ROW_ID | ASSERT_SCALAR_SUBQUERY_ID
    )
}

#[cfg(test)]
pub(crate) fn bind_assert_true(
    catalog: &dyn crate::compiler::SqlFunctionCatalog,
    arguments: &[FunctionArgument],
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<ResolvedFunctionBinding, FunctionBindingError> {
    bind_assertion(catalog, ASSERT_TRUE_ID, arguments, control)
}

pub(crate) fn bind_assertion(
    catalog: &dyn crate::compiler::SqlFunctionCatalog,
    id: &'static str,
    arguments: &[FunctionArgument],
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<ResolvedFunctionBinding, FunctionBindingError> {
    let function = novarocks_functions::FunctionId::try_new(id).expect("frozen assertion identity");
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
    crate::analyzer::sql_logical_projection(result.logical_type())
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
            let mut arguments = Vec::new();
            arguments
                .try_reserve_exact(arg_types.len())
                .map_err(|_| novarocks_scalar_types::CompileControlError::ResourceExhausted)?;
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
        ordinary: &[FunctionArgument],
        lambda_ordinal: usize,
        lambda_arities: &[usize],
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<HigherOrderBindingCandidate, FunctionBindingError> {
        EngineFunctionCatalog::begin_higher_order_binding(
            self,
            name,
            ordinary,
            lambda_ordinal,
            lambda_arities,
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
        Some(BitwiseAnd | BitwiseOr | BitwiseXor) => {
            require_sql_aggregate_input(arguments, DataType::Int64)
        }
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
    if window {
        let binding = catalog.select_window_aggregate(name, request, control)?;
        if distinct {
            use novarocks_functions::AggregateSemantics::{Max, MaxBy, Min, MinBy};
            use novarocks_scalar_types::{CompilePhase, is_orderable_observed};
            // An orderable key belongs to the public signature. Resolve it
            // before function ORDER BY, unlike payload comparability.
            let key = match binding.aggregate_semantics() {
                Some(Min | Max) => Some(0),
                Some(MinBy | MaxBy) => Some(1),
                _ => None,
            };
            if let Some(index) = key
                && let Some(FunctionArgumentType::Value(value)) =
                    binding.selected.argument_types.get(index)
                && !is_orderable_observed(value.value_type(), |_| {
                    control.checkpoint(CompilePhase::FunctionSpecialization, 1)
                })?
            {
                return Err(FunctionBindingError::NoMatchingOverload);
            }
        }
        Ok(binding)
    } else if distinct {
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
    let lifecycle = if window {
        PureCallLifecycle::AggregateWindow { distinct, ordered }
    } else {
        PureCallLifecycle::AggregateModifiers { distinct, ordered }
    };
    if ordered {
        let selected = catalog
            .select_exact_for_lifecycle_observed(
                &binding.function_id,
                binding.kind,
                &binding.selected.overload,
                FunctionBindingRequest {
                    arguments,
                    logical_argument_count: binding.logical_argument_count,
                    expected_result_type: None,
                },
                lifecycle,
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
            work.step()?;
            work.flush()?;
            arguments
                .try_reserve(1)
                .map_err(|_| novarocks_scalar_types::CompileControlError::ResourceExhausted)?;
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
    let catalog = test_metadata![Aggregate];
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
    let builtin = installed![Identity];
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

#[cfg(test)]
pub(crate) use crate::testkit::test_exact_aggregate_catalog;

#[cfg(test)]
mod tests;
