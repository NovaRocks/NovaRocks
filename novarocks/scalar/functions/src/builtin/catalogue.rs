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

//! Builtin declarations and exact binding owned by the function implementation.

use crate::FunctionBundleContributor;
use std::sync::Arc;
#[cfg(test)]
use std::sync::LazyLock;

use crate::{
    AggregateBindingDeclaration, AggregateOverloadIdentity, AggregateSignatureResolver,
    AggregateStateFormatIdentity, EngineFunctionCatalog, EngineFunctionCatalogBuilder,
    FunctionArgument, FunctionArgumentEvaluation, FunctionArgumentType, FunctionBindingDeclaration,
    FunctionBindingError, FunctionBindingRequest, FunctionBindingResolver,
    FunctionBindingSelection, FunctionCatalogError, FunctionDefinition, FunctionFailureBehavior,
    FunctionId, FunctionKind, FunctionOverloadDeclaration, FunctionOverloadId,
    FunctionPublicSignature, FunctionResolutionError, FunctionResultType, FunctionSemantics,
    FunctionValueType, FunctionVisibility, ResolvedAggregateSignature, ResolvedFunctionBinding,
};
use arrow_schema::DataType;

use super::registry;
use crate::authoring::fixed::request_types_with_constants;
use crate::binding_control;
use crate::scalar_construction::{borrow_creator, with_binding_creation};

use crate::FunctionVolatility;
#[cfg(test)]
use crate::signature::declared_list;
use novarocks_scalar_types::{CompileCheckpoints, PureCompileControl, ValueLogicalType};
pub fn resolved_aggregate_signature_from_binding(
    binding: ResolvedFunctionBinding,
) -> Result<ResolvedAggregateSignature, FunctionResolutionError> {
    let FunctionResultType::Scalar(output) = binding.selected.result_type else {
        return Err(FunctionResolutionError::BadSignature(
            "aggregate function selected a relation result".into(),
        ));
    };
    let aggregate = binding.selected.aggregate.ok_or_else(|| {
        FunctionResolutionError::BadSignature(
            "aggregate function selected no intermediate state".into(),
        )
    })?;
    let argument_types = binding
        .selected
        .argument_types
        .into_iter()
        .map(|argument| match argument {
            FunctionArgumentType::Value(value) => Ok(value.data_type().clone()),
            FunctionArgumentType::Lambda { .. } | FunctionArgumentType::CandidateGroup { .. } => {
                Err(FunctionResolutionError::BadSignature(
                    "aggregate update channel requires a value".into(),
                ))
            }
        })
        .collect::<Result<Vec<_>, _>>()?;
    Ok(ResolvedAggregateSignature {
        overload: AggregateOverloadIdentity::from(&binding.selected.overload),
        argument_types,
        intermediate_type: aggregate.intermediate_type.data_type().clone(),
        output_type: output.data_type().clone(),
        state_format: aggregate.state_format,
    })
}

pub fn resolve_bound_aggregate(
    catalog: &EngineFunctionCatalog,
    name: &str,
    logical_arg_types: &[DataType],
    update_arg_types: &[DataType],
    trusted: bool,
    control: &dyn PureCompileControl,
) -> Result<ResolvedAggregateSignature, FunctionResolutionError> {
    let mut work = CompileCheckpoints::try_new(
        control,
        novarocks_scalar_types::CompilePhase::FunctionSpecialization,
    )?;
    let result = (|| {
        let mut arguments = Vec::with_capacity(update_arg_types.len());
        for data_type in update_arg_types {
            work.step()?;
            arguments.push(FunctionArgument::Value {
                value_type: FunctionValueType::try_with_logical_type(
                    data_type.clone(),
                    true,
                    ValueLogicalType::Physical,
                )
                .map_err(|error| FunctionResolutionError::BadSignature(error.to_string()))?,
                constant: None,
            });
        }
        let request = FunctionBindingRequest {
            expected_result_type: None,
            arguments: &arguments,
            logical_argument_count: logical_arg_types.len(),
        };
        work.flush()?;
        let binding = if trusted {
            catalog.resolve_bound_trusted(name, FunctionKind::Aggregate, request, work.control())
        } else {
            catalog.resolve_bound_user(name, FunctionKind::Aggregate, request, work.control())
        }
        .map_err(|error| match error {
            FunctionBindingError::Control(error) => FunctionResolutionError::Control(error),
            FunctionBindingError::UnknownFunction => FunctionResolutionError::UnknownFunction,
            FunctionBindingError::HiddenFunction => FunctionResolutionError::HiddenFunction,
            FunctionBindingError::NoMatchingOverload => {
                FunctionResolutionError::NoMatchingSignature { candidates: 1 }
            }
            other => FunctionResolutionError::BadSignature(other.to_string()),
        })?;
        // Projection preserves the legacy carrier result; its returned channels
        // are visited here, while deep Arrow clones remain library operations.
        for _ in &binding.selected.argument_types {
            work.step()?;
        }
        resolved_aggregate_signature_from_binding(binding)
    })();
    if matches!(result, Err(FunctionResolutionError::Control(_))) {
        return result;
    }
    work.finish()?;
    result
}

type AggregatePublicSignatures = &'static [(&'static str, &'static str)];

#[derive(Clone, Copy)]
struct AggregateDeclaration {
    name: &'static str,
    signature: &'static str,
    min_args: usize,
    max_args: usize,
    public_signatures: AggregatePublicSignatures,
    variant_count_keys: bool,
}

impl AggregateDeclaration {
    const fn exact(name: &'static str, args: usize, signature: &'static str) -> Self {
        Self {
            name,
            signature,
            min_args: args,
            max_args: args,
            public_signatures: &[],
            variant_count_keys: false,
        }
    }

    fn for_logical_arity(self, arity: usize) -> Self {
        if arity == 2 && matches!(self.name, "min" | "max") {
            Self::exact(self.name, 2, "(any,i64)->list<any>").public(&[("T, bigint", "array(T)")])
        } else {
            self
        }
    }

    fn is_top_n(self) -> bool {
        self.min_args == 2 && matches!(self.name, "min" | "max")
    }

    fn operation(self) -> &'static str {
        match (self.is_top_n(), self.name) {
            (true, "min") => "min_n",
            (true, "max") => "max_n",
            _ => self.name,
        }
    }

    fn for_variant_count_keys(mut self) -> Self {
        self.variant_count_keys = true;
        self.signature = "(variant-key...)->i64";
        self
    }

    fn overload_suffix(self) -> &'static str {
        if self.variant_count_keys {
            "/variant-key-v1"
        } else if self.is_top_n() {
            "/top-n-v1"
        } else {
            "/derived-v1"
        }
    }

    fn overload(self) -> String {
        format!("builtin.aggregate/{}{}", self.name, self.overload_suffix())
    }

    fn state_suffix(self) -> &'static str {
        if self.variant_count_keys {
            "/variant-key-state-v1"
        } else if self.is_top_n() {
            "/top-n-state-v1"
        } else if self.name == "sum" {
            "/state-v2"
        } else {
            "/state-v1"
        }
    }

    fn state_format(self) -> String {
        format!("novarocks/{}{}", self.name, self.state_suffix())
    }

    const fn ranged(
        name: &'static str,
        min_args: usize,
        max_args: usize,
        signature: &'static str,
    ) -> Self {
        Self {
            name,
            signature,
            min_args,
            max_args,
            public_signatures: &[],
            variant_count_keys: false,
        }
    }

    const fn public(mut self, signatures: AggregatePublicSignatures) -> Self {
        self.public_signatures = signatures;
        self
    }
}

pub(crate) struct BuiltinAggregateResolver {
    declaration: AggregateDeclaration,
}

impl AggregateSignatureResolver for BuiltinAggregateResolver {
    fn resolve_aggregate(
        &self,
        argument_types: &[DataType],
    ) -> Result<ResolvedAggregateSignature, FunctionResolutionError> {
        let declaration = self.declaration.for_logical_arity(argument_types.len());
        if !(declaration.min_args..=declaration.max_args).contains(&argument_types.len()) {
            return Err(FunctionResolutionError::NoMatchingSignature { candidates: 1 });
        }
        self.resolve_update_signature(&builtin_overload_identity(declaration)?, argument_types)
    }

    fn supports_ordered_update_channels(&self) -> bool {
        builtin_supports_ordered_update_channels(self.declaration.name)
    }

    fn state_argument_contract(
        &self,
        selected_overload: &AggregateOverloadIdentity,
    ) -> Result<novarocks_scalar_types::AggregateStateArgumentContract, FunctionResolutionError>
    {
        let declaration = self.declaration_for_overload(selected_overload)?;
        if selected_overload != &builtin_overload_identity(declaration)? {
            return Err(FunctionResolutionError::BadSignature(
                "builtin aggregate state contract references a foreign overload".into(),
            ));
        }
        Ok(builtin_aggregate_state_argument_contract(
            declaration.operation(),
        ))
    }

    fn resolve_update_signature(
        &self,
        selected_overload: &AggregateOverloadIdentity,
        update_argument_types: &[DataType],
    ) -> Result<ResolvedAggregateSignature, FunctionResolutionError> {
        let declaration = self.declaration_for_overload(selected_overload)?;
        let overload = builtin_overload_identity(declaration)?;
        if selected_overload != &overload {
            return Err(FunctionResolutionError::BadSignature(format!(
                "builtin aggregate `{}` has no selected overload `{}`",
                declaration.name,
                selected_overload.as_str()
            )));
        }
        if !builtin_supports_ordered_update_channels(declaration.name)
            && !(declaration.min_args..=declaration.max_args).contains(&update_argument_types.len())
        {
            return Err(FunctionResolutionError::BadSignature(format!(
                "builtin aggregate `{}` does not support additional update channels",
                declaration.name
            )));
        }
        let (output_type, intermediate_type) = crate::aggregate_types::infer_agg_function_types(
            declaration.operation(),
            update_argument_types,
            false,
        )
        .map_err(FunctionResolutionError::BadSignature)?;
        let intermediate_type = intermediate_type.ok_or_else(|| {
            FunctionResolutionError::BadSignature(format!(
                "aggregate `{}` has no intermediate type",
                declaration.name
            ))
        })?;
        Ok(ResolvedAggregateSignature {
            overload,
            argument_types: update_argument_types.to_vec(),
            intermediate_type,
            output_type,
            state_format: AggregateStateFormatIdentity::try_new(declaration.state_format())
                .map_err(|error| FunctionResolutionError::BadSignature(error.to_string()))?,
        })
    }
}

// The original implementation declaration authors state interpretation facts;
// downstream planners/codecs never infer them from names or carrier types.
fn builtin_aggregate_state_argument_contract(
    name: &str,
) -> novarocks_scalar_types::AggregateStateArgumentContract {
    use novarocks_scalar_types::AggregateStateArgumentContract;
    match name {
        "count" | "min" | "max" => AggregateStateArgumentContract::ValueRootNullabilityIndependent,
        _ => AggregateStateArgumentContract::ExactSignature,
    }
}

struct BuiltinAggregateDecision<'a> {
    declaration: AggregateDeclaration,
    request: FunctionBindingRequest<'a>,
    output: crate::aggregate_types::AggregateTypeRecipe<'a>,
    intermediate: Option<crate::aggregate_types::AggregateTypeRecipe<'a>>,
}

impl BuiltinAggregateDecision<'_> {
    fn matches_selected(
        &self,
        selected: &FunctionBindingSelection,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<bool, FunctionBindingError> {
        let name = self.declaration.name;
        if selected.argument_types.len() != self.request.arguments.len()
            || !builtin_identity_matches(
                selected.overload.as_str(),
                "builtin.aggregate/",
                name,
                self.declaration.overload_suffix(),
                work,
            )?
        {
            return Ok(false);
        }
        for (actual, expected) in selected.argument_types.iter().zip(self.request.arguments) {
            work.step()?;
            let (
                FunctionArgumentType::Value(actual),
                FunctionArgument::Value {
                    value_type: expected,
                    ..
                },
            ) = (actual, expected)
            else {
                return Ok(false);
            };
            if !actual.exactly_equals_checked_observed(expected, || {
                work.step().map_err(FunctionBindingError::from)
            })? {
                return Ok(false);
            }
        }
        let FunctionResultType::Scalar(output) = &selected.result_type else {
            return Ok(false);
        };
        if !self.output.matches_value_observed(
            output.typed_binding().borrowed(),
            builtin_aggregate_output_nullable(name),
            ValueLogicalType::Physical,
            work,
        )? {
            return Ok(false);
        }
        let Some(intermediate) = &self.intermediate else {
            return Ok(selected.aggregate.is_none());
        };
        let Some(state) = &selected.aggregate else {
            return Ok(false);
        };
        if state.state_argument_contract
            != builtin_aggregate_state_argument_contract(self.declaration.operation())
        {
            return Ok(false);
        }
        if !builtin_identity_matches(
            state.state_format.as_str(),
            "novarocks/",
            name,
            self.declaration.state_suffix(),
            work,
        )? {
            return Ok(false);
        }
        intermediate.matches_value_observed(
            state.intermediate_type.typed_binding().borrowed(),
            builtin_aggregate_intermediate_nullable(name),
            ValueLogicalType::Physical,
            work,
        )
    }

    fn materialize_pure(
        &self,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<FunctionBindingSelection, FunctionBindingError> {
        let name = self.declaration.name;
        work.flush()?;
        let output = self.output.materialize_value_pure(
            builtin_aggregate_output_nullable(name),
            ValueLogicalType::Physical,
        )?;
        work.step()?;
        let aggregate = if let Some(recipe) = &self.intermediate {
            let intermediate_type = recipe.materialize_value_pure(
                builtin_aggregate_intermediate_nullable(name),
                ValueLogicalType::Physical,
            )?;
            binding_control::value_type(&intermediate_type, work)?;
            Some(crate::AggregateBindingSelection {
                state_argument_contract: builtin_aggregate_state_argument_contract(
                    self.declaration.operation(),
                ),
                intermediate_type,
                state_format: AggregateStateFormatIdentity::try_from_boxed(
                    self.declaration.state_format().into_boxed_str(),
                )
                .map_err(|error| FunctionBindingError::InvalidBinding(error.to_string().into()))?,
            })
        } else {
            None
        };
        binding_control::value_type(&output, work)?;
        Ok(FunctionBindingSelection {
            overload: FunctionOverloadId::try_from_boxed(
                self.declaration.overload().into_boxed_str(),
            )
            .map_err(|error| FunctionBindingError::InvalidBinding(error.to_string().into()))?,
            argument_types: binding_control::argument_types(self.request, work)?,
            result_type: FunctionResultType::Scalar(output),
            aggregate,
        })
    }
}

/// Compare the actual owner's segmented identity without allocating a formatted
/// expected label. This is content identity, never pointer/capability identity.
fn builtin_identity_matches(
    actual: &str,
    prefix: &str,
    name: &str,
    suffix: &str,
    work: &mut CompileCheckpoints<'_>,
) -> Result<bool, FunctionBindingError> {
    work.step()?;
    if actual.len() != prefix.len() + name.len() + suffix.len() {
        return Ok(false);
    }
    for (actual, expected) in actual
        .bytes()
        .zip(prefix.bytes().chain(name.bytes()).chain(suffix.bytes()))
    {
        work.step()?;
        if actual != expected {
            return Ok(false);
        }
    }
    Ok(true)
}

impl BuiltinAggregateResolver {
    fn declaration_for_overload(
        &self,
        overload: &AggregateOverloadIdentity,
    ) -> Result<AggregateDeclaration, FunctionResolutionError> {
        if self.declaration.name == "multi_distinct_count"
            && overload.as_str() == super::aggregate_count_distinct_kernel::VARIANT_OVERLOAD
        {
            return Ok(self.declaration.for_variant_count_keys());
        }
        let alternate = self.declaration.for_logical_arity(2);
        if alternate.is_top_n() && overload == &builtin_overload_identity(alternate)? {
            return Ok(alternate);
        }
        Ok(self.declaration)
    }

    fn value_decision<'a>(
        &self,
        request: FunctionBindingRequest<'a>,
        selected: Option<&FunctionOverloadId>,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<BuiltinAggregateDecision<'a>, FunctionBindingError> {
        request_types_with_constants(request, work)?;
        let mut declaration = self
            .declaration
            .for_logical_arity(request.logical_argument_count);
        let name = declaration.name;
        let arguments = crate::aggregate_types::AggregateTypeArguments::Values(request.arguments);
        for argument in request.arguments {
            work.step()?;
            if !matches!(argument, FunctionArgument::Value { .. }) {
                return Err(FunctionBindingError::NoMatchingOverload);
            }
        }
        if !(declaration.min_args..=declaration.max_args).contains(&request.logical_argument_count)
        {
            return Err(FunctionBindingError::NoMatchingOverload);
        }
        if !builtin_supports_ordered_update_channels(name)
            && !(declaration.min_args..=declaration.max_args).contains(&arguments.len())
        {
            return Err(FunctionBindingError::NoMatchingOverload);
        }
        if name == "multi_distinct_count" {
            use super::aggregate_count_distinct_kernel::{
                contains_variant, supports_variant_count,
            };
            let mut has_variant = false;
            for index in 0..request.logical_argument_count {
                let source = arguments
                    .value_type(index)
                    .ok_or(FunctionBindingError::NoMatchingOverload)?;
                has_variant |= contains_variant(source.value_type(), work)?;
            }
            if has_variant {
                let tuple = request.logical_argument_count > 1;
                for index in 0..request.logical_argument_count {
                    let source = arguments
                        .value_type(index)
                        .ok_or(FunctionBindingError::NoMatchingOverload)?;
                    if !supports_variant_count(source, tuple, |_| work.step())? {
                        return Err(FunctionBindingError::NoMatchingOverload);
                    }
                }
                declaration = declaration.for_variant_count_keys();
            }
        }
        if name == "listagg" {
            let text = match arguments.data_type(0) {
                Some(ty @ (DataType::Utf8 | DataType::Utf8View)) => ty,
                _ => return Err(FunctionBindingError::NoMatchingOverload),
            };
            for (arg, expected) in request.arguments.iter().zip([
                text,
                text,
                &DataType::Boolean,
                text,
                &DataType::Boolean,
            ]) {
                work.step()?;
                let FunctionArgument::Value { value_type, .. } = arg else {
                    return Err(FunctionBindingError::NoMatchingOverload);
                };
                if value_type.data_type() != expected
                    || value_type.logical_type() != ValueLogicalType::Physical
                {
                    return Err(FunctionBindingError::NoMatchingOverload);
                }
            }
        }
        if declaration.is_top_n()
            && !matches!(
                request.arguments[1],
                FunctionArgument::Value { ref value_type, .. }
                    if value_type.logical_type() == ValueLogicalType::Physical
                       && value_type.data_type() == &DataType::Int64
            )
        {
            return Err(FunctionBindingError::NoMatchingOverload);
        }
        if matches!(name, "min" | "max")
            && arguments
                .value_type(0)
                .is_some_and(|value| value.logical_type() == ValueLogicalType::Json)
        {
            return Err(FunctionBindingError::NoMatchingOverload);
        }
        if let Some(overload) = selected
            && !builtin_identity_matches(
                overload.as_str(),
                "builtin.aggregate/",
                name,
                declaration.overload_suffix(),
                work,
            )?
        {
            return Err(FunctionBindingError::InvalidBinding(
                "builtin aggregate references a foreign overload".into(),
            ));
        }
        if matches!(
            name,
            "sum"
                | "multi_distinct_sum"
                | "avg"
                | "multi_distinct_avg"
                | "corr"
                | "covar_pop"
                | "covar_samp"
                | "var_pop"
                | "var_samp"
                | "variance"
                | "variance_pop"
                | "variance_samp"
                | "stddev"
                | "stddev_pop"
                | "stddev_samp"
                | "std"
        ) {
            for index in 0..request.logical_argument_count {
                work.step()?;
                let value = arguments
                    .value_type(index)
                    .ok_or(FunctionBindingError::NoMatchingOverload)?;
                let largeint = matches!(name, "sum" | "multi_distinct_sum")
                    && value.logical_type() == ValueLogicalType::LargeInt;
                if !largeint
                    && (value.logical_type() != ValueLogicalType::Physical
                        || matches!(value.data_type(), DataType::FixedSizeBinary(_)))
                {
                    return Err(FunctionBindingError::NoMatchingOverload);
                }
            }
        }
        let (output, intermediate) =
            crate::aggregate_types::aggregate_type_recipes(declaration.operation(), arguments)
                .map_err(|error| FunctionBindingError::InvalidBinding(error.into()))?;
        work.step()?;
        Ok(BuiltinAggregateDecision {
            declaration,
            request,
            output,
            intermediate: (arguments.len() == request.logical_argument_count)
                .then_some(intermediate),
        })
    }

    fn bind_value_selection(
        &self,
        request: FunctionBindingRequest<'_>,
        selected: Option<&FunctionOverloadId>,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<FunctionBindingSelection, FunctionBindingError> {
        self.value_decision(request, selected, work)?
            .materialize_pure(work)
    }
}

impl crate::BorrowedBindingResolver for BuiltinAggregateResolver {}

impl FunctionBindingResolver for BuiltinAggregateResolver {
    fn resolve(
        &self,
        request: FunctionBindingRequest<'_>,
        control: &dyn PureCompileControl,
    ) -> Result<FunctionBindingSelection, FunctionBindingError> {
        binding_control::scope(control, |work| {
            self.bind_value_selection(request, None, work)
        })
    }
    fn select_at_overload_observed(
        &self,
        overload: &FunctionOverloadId,
        request: FunctionBindingRequest<'_>,
        control: &dyn PureCompileControl,
    ) -> Result<FunctionBindingSelection, FunctionBindingError> {
        binding_control::scope(control, |work| {
            self.bind_value_selection(request, Some(overload), work)
        })
    }

    fn validate_selected(
        &self,
        selected: &FunctionBindingSelection,
        request: FunctionBindingRequest<'_>,
        control: &dyn PureCompileControl,
    ) -> Result<(), FunctionBindingError> {
        binding_control::scope(control, |work| {
            let decision = self.value_decision(request, Some(&selected.overload), work)?;
            if decision.matches_selected(selected, work)? {
                Ok(())
            } else {
                Err(FunctionBindingError::InvalidBinding(
                    "selected aggregate overload differs from exact registry resolution".into(),
                ))
            }
        })
    }
}

/// Nullability for aggregate results, including groups with no contributing values.
///
/// NDV and approx_count_distinct can return NULL for an empty group.
fn builtin_aggregate_output_nullable(name: &str) -> bool {
    !matches!(
        name,
        "count"
            | novarocks_scalar_types::JSON_GROUP_REPRESENTATIVE_NAME
            | "count_if"
            | "multi_distinct_count"
            | "count_state_signed"
            | "sum_state_signed"
            | "avg_state_signed"
            | "min_state_signed"
            | "max_state_signed"
            | "bool_or_state_signed"
            | "bool_and_state_signed"
    )
}

fn builtin_aggregate_intermediate_nullable(name: &str) -> bool {
    name == novarocks_scalar_types::JSON_GROUP_REPRESENTATIVE_NAME
        || builtin_aggregate_output_nullable(name)
}

fn builtin_supports_ordered_update_channels(name: &str) -> bool {
    matches!(name, "array_agg" | "array_agg_distinct" | "listagg")
}

/// How one builtin aggregate's single overload is spelled.
///
/// It names the family its function names, the way a scalar overload does: a
/// bare `builtin/count/v1` cannot be proven to belong to the aggregate `count`
/// rather than to any other function of that name. The backend spells this
/// same identity for itself when it registers implementations, so that sealing
/// compares two independently written sets rather than one copied twice.
fn builtin_aggregate_overload(name: &str) -> String {
    format!("builtin.aggregate/{name}/derived-v1")
}

/// How one builtin aggregate's state format is spelled. SUM's exact state is
/// its second format: the first carried the result type as its intermediate.
pub(crate) fn builtin_aggregate_state_format(name: &str) -> String {
    match name {
        "sum" => "novarocks/sum/state-v2".to_owned(),
        name => format!("novarocks/{name}/state-v1"),
    }
}

fn builtin_overload_identity(
    declaration: AggregateDeclaration,
) -> Result<AggregateOverloadIdentity, FunctionResolutionError> {
    FunctionOverloadId::try_new(declaration.overload())
        .map(|id| AggregateOverloadIdentity::from(&id))
        .map_err(|error| FunctionResolutionError::BadSignature(error.to_string()))
}

const INTERNAL_ONE_ARG_AGGREGATES: &[&str] = &[
    novarocks_scalar_types::JSON_GROUP_REPRESENTATIVE_NAME,
    "count_distinct_state",
    "count_distinct_state_merge",
    "approx_count_distinct_state_merge",
    "avg_state_merge",
    "bool_and_state_merge",
    "bool_or_state_merge",
    "count_state_merge",
    "max_state_merge",
    "min_state_merge",
    "sum_state_merge",
    "multi_distinct_avg",
    "multi_distinct_sum",
];

const STATE_ONE_ARG_AGGREGATES: &[&str] = &[
    "approx_count_distinct_state",
    "avg_state",
    "bool_and_state",
    "bool_or_state",
    "count_state",
    "max_state",
    "min_state",
    "sum_state",
];

const SIGNED_STATE_ONE_ARG_AGGREGATES: &[&str] = &[
    "approx_count_distinct_state_signed",
    "avg_state_signed",
    "bool_and_state_signed",
    "bool_or_state_signed",
    "count_distinct_state_signed",
    "count_state_signed",
    "max_state_signed",
    "min_state_signed",
    "sum_state_signed",
];

fn builtin_aggregate_declarations() -> Vec<AggregateDeclaration> {
    let mut declarations = Vec::new();
    declarations.extend(
        INTERNAL_ONE_ARG_AGGREGATES
            .iter()
            .copied()
            .map(|name| AggregateDeclaration::exact(name, 1, "(any)->derived")),
    );
    declarations.extend(
        STATE_ONE_ARG_AGGREGATES
            .iter()
            .copied()
            .map(|name| AggregateDeclaration::exact(name, 1, "(any)->binary")),
    );
    declarations.extend(
        SIGNED_STATE_ONE_ARG_AGGREGATES
            .iter()
            .copied()
            .map(|name| AggregateDeclaration::exact(name, 1, "(row(value,change_op))->binary")),
    );
    // These derived binding families retain one stable execution identity
    // even when the SQL owner offers several concrete call shapes.
    let simple_families: &[(&[&str], AggregatePublicSignatures)] = &[
        (&["any_value", "min", "max"], &[("T", "T")]),
        (&["approx_count_distinct", "ndv"], &[("T", "bigint")]),
        (&["array_agg", "array_agg_distinct"], &[("T", "array(T)")]),
        (
            &["bool_and", "bool_or", "booland_agg", "boolor_agg"],
            &[("boolean", "boolean")],
        ),
        (&["count_if"], &[("boolean", "bigint")]),
        (
            &["avg"],
            &[
                ("bigint", "double"),
                ("real", "double"),
                ("double", "double"),
                ("decimal(p,s)", "decimal(38,output_scale)"),
            ],
        ),
        (
            &["sum"],
            &[
                ("bigint", "bigint"),
                ("real", "double"),
                ("double", "double"),
                ("decimal(p,s)", "decimal(38,s)"),
            ],
        ),
        (
            &[
                "variance",
                "variance_pop",
                "variance_samp",
                "var_pop",
                "var_samp",
                "stddev",
                "stddev_pop",
                "stddev_samp",
                "std",
            ],
            &[("double", "double")],
        ),
    ];
    for &(names, signatures) in simple_families {
        declarations.extend(
            names.iter().map(|name| {
                AggregateDeclaration::exact(name, 1, "(any)->derived").public(signatures)
            }),
        );
    }
    declarations.extend([
        AggregateDeclaration::ranged("count", 0, 1, "()->i64 | (any)->i64")
            .public(&[("", "bigint"), ("T", "bigint")]),
        AggregateDeclaration::ranged("multi_distinct_count", 1, usize::MAX, "(any...)->i64"),
        AggregateDeclaration::exact("listagg", 5, "(utf8,utf8,bool,utf8,bool)->utf8")
            .public(&[("varchar, varchar, boolean, varchar, boolean", "varchar")]),
        AggregateDeclaration::exact("map_agg", 2, "(any,any)->map").public(&[("K, V", "map(K,V)")]),
        AggregateDeclaration::exact("max_by", 2, "(any,any)->any").public(&[("V, K", "V")]),
        AggregateDeclaration::exact("min_by", 2, "(any,any)->any").public(&[("V, K", "V")]),
        AggregateDeclaration::exact("min_n", 2, "(any,i64)->list<any>")
            .public(&[("T, bigint", "array(T)")]),
        AggregateDeclaration::exact("max_n", 2, "(any,i64)->list<any>")
            .public(&[("T, bigint", "array(T)")]),
        AggregateDeclaration::exact("corr", 2, "(any,any)->f64")
            .public(&[("double, double", "double")]),
        AggregateDeclaration::exact("covar_pop", 2, "(any,any)->f64")
            .public(&[("double, double", "double")]),
        AggregateDeclaration::exact("covar_samp", 2, "(any,any)->f64")
            .public(&[("double, double", "double")]),
        AggregateDeclaration::ranged("percentile_approx", 2, 3, "(any,f64[,i64])->f64").public(&[
            ("double, double", "double"),
            ("double, double, bigint", "double"),
            ("double, array(double)", "array(double)"),
            ("double, array(double), bigint", "array(double)"),
        ]),
        AggregateDeclaration::ranged(
            "percentile_approx_weighted",
            3,
            4,
            "(any,i64,f64[,i64])->f64",
        )
        .public(&[
            ("double, bigint, double", "double"),
            ("double, bigint, double, bigint", "double"),
            ("double, bigint, array(double)", "array(double)"),
            ("double, bigint, array(double), bigint", "array(double)"),
        ]),
        AggregateDeclaration::ranged("approx_top_k", 1, 3, "(any[,i64[,i64]])->list<struct>")
            .public(&[
                ("T", "array(row(item T,count bigint))"),
                ("T, bigint", "array(row(item T,count bigint))"),
                ("T, bigint, bigint", "array(row(item T,count bigint))"),
            ]),
    ]);
    declarations.sort_unstable_by_key(|declaration| declaration.name);
    declarations
}

pub(super) const BUILTIN_UNNEST_FUNCTION_ID: &str = "builtin.table/unnest/v1";
pub(super) const BUILTIN_UNNEST_OVERLOAD_ID: &str = "builtin.table/unnest/array-variadic-v1";

pub(super) struct BuiltinUnnestResolver;

fn bind_builtin_unnest_with_creation<H>(
    request: FunctionBindingRequest<'_>,
    original_overload: Option<&FunctionOverloadId>,
    mut creation: Option<&mut dyn novarocks_scalar_types::ValueSchemaCreationScope<H>>,
    work: &mut CompileCheckpoints<'_>,
) -> Result<FunctionBindingSelection, crate::FunctionBindingCreationFailure<H>> {
    if request.logical_argument_count != request.arguments.len() || request.arguments.is_empty() {
        return Err(FunctionBindingError::NoMatchingOverload.into());
    }
    with_binding_creation(borrow_creator(&mut creation), work, |c| {
        c.array::<FunctionArgumentType>(request.arguments.len())
    })?;
    let mut argument_types = Vec::with_capacity(request.arguments.len());
    with_binding_creation(borrow_creator(&mut creation), work, |c| {
        c.array::<FunctionValueType>(request.arguments.len())
    })?;
    let mut result_columns = Vec::with_capacity(request.arguments.len());
    for argument in request.arguments {
        work.step()?;
        let FunctionArgument::Value { value_type, .. } = argument else {
            return Err(FunctionBindingError::NoMatchingOverload.into());
        };
        let DataType::List(_) = value_type.data_type() else {
            return Err(FunctionBindingError::NoMatchingOverload.into());
        };
        argument_types.push(FunctionArgumentType::Value(value_type.clone()));
        // The current UNNEST operator exposes nullable output slots so a
        // lateral left join can null-extend them without changing its binding.
        if value_type.logical_type() != ValueLogicalType::Physical {
            return Err(FunctionBindingError::NoMatchingOverload.into());
        }
        let mut result = with_binding_creation(borrow_creator(&mut creation), work, |c| {
            c.child(value_type, 0)
        })?
        .ok_or(FunctionBindingError::NoMatchingOverload)?;
        result = with_binding_creation(borrow_creator(&mut creation), work, |c| {
            c.nullable(&result, true)
        })?;
        result_columns.push(result);
    }
    let overload = match original_overload {
        None => FunctionOverloadId::try_new(BUILTIN_UNNEST_OVERLOAD_ID)
            .map_err(|error| FunctionBindingError::InvalidBinding(error.to_string().into()))?,
        // The actual immutable declaration, never the selected binding, owns
        // this label. Validation creates no replacement identity backing.
        Some(original) => original.clone_observed(|| work.step())?,
    };
    let argument_types = with_binding_creation(borrow_creator(&mut creation), work, |c| {
        c.publish_arguments(argument_types)
    })?;
    let result_columns = with_binding_creation(borrow_creator(&mut creation), work, |c| {
        c.publish_facts(result_columns)
    })?;
    Ok(FunctionBindingSelection {
        overload,
        argument_types,
        result_type: FunctionResultType::Relation(result_columns),
        aggregate: None,
    })
}

fn bind_builtin_unnest(
    request: FunctionBindingRequest<'_>,
    work: &mut CompileCheckpoints<'_>,
) -> Result<FunctionBindingSelection, FunctionBindingError> {
    bind_builtin_unnest_with_creation::<std::convert::Infallible>(request, None, None, work)
        .map_err(crate::FunctionBindingCreationFailure::into_pure)
}

impl BuiltinUnnestResolver {
    fn selection_at_overload_with_creation<H>(
        &self,
        overload: &FunctionOverloadId,
        request: FunctionBindingRequest<'_>,
        original_overload: Option<&FunctionOverloadId>,
        creation: Option<&mut dyn novarocks_scalar_types::ValueSchemaCreationScope<H>>,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<FunctionBindingSelection, crate::FunctionBindingCreationFailure<H>> {
        request_types_with_constants(request, work)?;
        if overload.as_str() != BUILTIN_UNNEST_OVERLOAD_ID {
            return Err(FunctionBindingError::UnknownOverload(overload.clone()).into());
        }
        bind_builtin_unnest_with_creation(request, original_overload, creation, work)
    }
    pub(crate) fn validate_selected_with_creator_in<H>(
        &self,
        selected: &FunctionBindingSelection,
        request: FunctionBindingRequest<'_>,
        original_overload: &FunctionOverloadId,
        creation: &mut dyn novarocks_scalar_types::ValueSchemaCreationScope<H>,
        control: &dyn PureCompileControl,
    ) -> Result<(), crate::FunctionBindingCreationFailure<H>> {
        self.validate_selected_with_creation(
            selected,
            request,
            Some(original_overload),
            Some(creation),
            control,
        )
    }
    fn validate_selected_with_creation<H>(
        &self,
        selected: &FunctionBindingSelection,
        request: FunctionBindingRequest<'_>,
        original_overload: Option<&FunctionOverloadId>,
        creation: Option<&mut dyn novarocks_scalar_types::ValueSchemaCreationScope<H>>,
        control: &dyn PureCompileControl,
    ) -> Result<(), crate::FunctionBindingCreationFailure<H>> {
        binding_control::created_scope(control, |work| {
            let expected = self.selection_at_overload_with_creation(
                &selected.overload,
                request,
                original_overload,
                creation,
                work,
            )?;
            if binding_control::same_selection(selected, &expected, work)? {
                Ok(())
            } else {
                Err(FunctionBindingError::InvalidBinding(
                    "selected UNNEST binding differs from its declared overload".into(),
                )
                .into())
            }
        })
    }
}

impl FunctionBindingResolver for BuiltinUnnestResolver {
    fn resolve(
        &self,
        request: FunctionBindingRequest<'_>,
        control: &dyn PureCompileControl,
    ) -> Result<FunctionBindingSelection, FunctionBindingError> {
        binding_control::scope(control, |work| {
            request_types_with_constants(request, work)?;
            bind_builtin_unnest(request, work)
        })
    }
    fn select_at_overload_observed(
        &self,
        overload: &FunctionOverloadId,
        request: FunctionBindingRequest<'_>,
        control: &dyn PureCompileControl,
    ) -> Result<FunctionBindingSelection, FunctionBindingError> {
        binding_control::scope(control, |work| {
            self.selection_at_overload_with_creation::<std::convert::Infallible>(
                overload, request, None, None, work,
            )
            .map_err(crate::FunctionBindingCreationFailure::into_pure)
        })
    }
    fn validate_selected(
        &self,
        selected: &FunctionBindingSelection,
        request: FunctionBindingRequest<'_>,
        control: &dyn PureCompileControl,
    ) -> Result<(), FunctionBindingError> {
        self.validate_selected_with_creation::<std::convert::Infallible>(
            selected, request, None, None, control,
        )
        .map_err(crate::FunctionBindingCreationFailure::into_pure)
    }
}

fn owned_public_signatures(forms: &[(&str, &str)]) -> Vec<FunctionPublicSignature> {
    forms
        .iter()
        .map(|&(args, result)| FunctionPublicSignature::new(args, result, ""))
        .collect()
}

pub(super) fn public_signature_error(error: FunctionBindingError) -> FunctionCatalogError {
    FunctionCatalogError::InvalidStableIdentity {
        subject: "builtin public signature",
        value: error.to_string().into(),
    }
}

/// Builtin functions awaiting migration to their function families.
pub struct LegacyBuiltinFunctions;

impl FunctionBundleContributor for LegacyBuiltinFunctions {
    fn contribute(
        &self,
        builder: &mut EngineFunctionCatalogBuilder,
    ) -> Result<(), FunctionCatalogError> {
        contribute_legacy_builtin_functions(builder)
    }
}

#[cfg(test)]
pub(crate) use contribute_legacy_builtin_functions as contribute_builtin_functions;

pub(crate) fn contribute_legacy_builtin_functions(
    builder: &mut EngineFunctionCatalogBuilder,
) -> Result<(), FunctionCatalogError> {
    for name in ["group_concat", "string_agg"] {
        builder.register_name_diagnostic(name, crate::NameDiagnostic::AnalyzeLambdaArgument)?;
    }
    registry::register_windows(builder)?;
    super::mv_numeric_owner::register(builder)?;
    super::mv_extremum_owner::register(builder)?;
    super::mv_sketch_owner::register(builder)?;
    for definition in super::approximate_owner::definitions()? {
        builder.register(definition)?;
    }
    for declaration in builtin_aggregate_declarations() {
        let mut register = |mut definition: FunctionDefinition| {
            if matches!(
                declaration.name,
                "array_agg_distinct"
                    | "booland_agg"
                    | "boolor_agg"
                    | "std"
                    | "variance_pop"
                    | "variance_samp"
                    | "min_n"
                    | "max_n"
                    | "ndv"
                    | "approx_count_distinct"
                    | "approx_top_k"
                    | "percentile_approx"
                    | "percentile_approx_weighted"
            ) {
                definition.visibility = FunctionVisibility::Hidden;
            }
            builder.register(definition)
        };
        let function_id = FunctionId::try_new(format!("builtin.aggregate/{}/v1", declaration.name))
            .map_err(|error| FunctionCatalogError::InvalidStableIdentity {
                subject: "builtin aggregate function",
                value: error.to_string().into(),
            })?;
        let overload_id = FunctionOverloadId::try_new(builtin_aggregate_overload(declaration.name))
            .map_err(|error| FunctionCatalogError::InvalidStableIdentity {
                subject: "builtin aggregate overload",
                value: error.to_string().into(),
            })?;
        let state_format =
            AggregateStateFormatIdentity::try_new(builtin_aggregate_state_format(declaration.name))
                .map_err(|error| FunctionCatalogError::InvalidStableIdentity {
                    subject: "builtin aggregate state format",
                    value: error.to_string().into(),
                })?;
        let mut public = Vec::new();
        if !declaration.public_signatures.is_empty() {
            public.push((
                overload_id.clone(),
                owned_public_signatures(declaration.public_signatures),
            ));
        }
        let overload = FunctionOverloadDeclaration {
            effects: match declaration.name {
                "listagg" => Some(super::aggregate_concat_owner::effects()),
                "array_agg" | "array_agg_distinct" => Some(super::aggregate_array_owner::effects()),
                "ndv" | "approx_count_distinct" => Some(super::aggregate_hll_owner::effects()),
                "map_agg" => Some(super::aggregate_map_owner::effects()),
                "count" => Some(super::aggregate_count_owner::effects()),
                "multi_distinct_count" => Some(super::aggregate_count_distinct_owner::effects()),
                "any_value" | novarocks_scalar_types::JSON_GROUP_REPRESENTATIVE_NAME => {
                    Some(super::aggregate_any_value_owner::effects())
                }
                "percentile_approx" | "percentile_approx_weighted" => {
                    Some(super::aggregate_approx_percentile_owner::effects())
                }
                "approx_top_k" => Some(super::aggregate_top_k_owner::effects()),
                "max_by" | "min_by" => Some(super::aggregate_by_owner::effects()),
                "min_n" | "max_n" => Some(super::aggregate_n_owner::effects()),
                "sum" => Some(super::aggregate_sum_owner::effects()),
                name if super::aggregate_distinct_numeric_kernel::operation(name).is_some() => {
                    Some(super::aggregate_distinct_numeric_owner::effects())
                }
                name if super::aggregate_basic::operation(name).is_some() => {
                    Some(super::aggregate_basic_owner::effects())
                }
                name if super::aggregate_extrema_owner::operation(name).is_some() => {
                    Some(super::aggregate_extrema_owner::effects())
                }
                _ => None,
            },
            semantics: FunctionSemantics {
                volatility: FunctionVolatility::Immutable,
                argument_evaluation: FunctionArgumentEvaluation::Eager,
                failure_behavior: FunctionFailureBehavior::Propagate,
                intrinsic_row_error:
                    novarocks_scalar_types::FunctionIntrinsicRowError::NotRowEvaluated,
            },
            identity: overload_id,
            argument_pattern: declaration.signature.into(),
            result_pattern: "derived".into(),
            aggregate: Some(AggregateBindingDeclaration {
                state_argument_contract: builtin_aggregate_state_argument_contract(
                    declaration.name,
                ),
                intermediate_pattern: "derived".into(),
                state_format,
            }),
        };
        let mut overloads = vec![overload];
        let alternate = declaration.for_logical_arity(2);
        if alternate.is_top_n() {
            let mut top_n = overloads[0].clone();
            top_n.identity =
                FunctionOverloadId::try_new(alternate.overload()).map_err(|error| {
                    FunctionCatalogError::InvalidStableIdentity {
                        subject: "builtin Top N overload",
                        value: error.to_string().into(),
                    }
                })?;
            top_n.argument_pattern = alternate.signature.into();
            top_n.aggregate = Some(AggregateBindingDeclaration {
                state_argument_contract: builtin_aggregate_state_argument_contract(
                    alternate.operation(),
                ),
                intermediate_pattern: "derived".into(),
                state_format: AggregateStateFormatIdentity::try_new(alternate.state_format())
                    .map_err(|error| FunctionCatalogError::InvalidStableIdentity {
                        subject: "builtin Top N state format",
                        value: error.to_string().into(),
                    })?,
            });
            public.push((
                top_n.identity.clone(),
                owned_public_signatures(alternate.public_signatures),
            ));
            overloads.push(top_n);
        }
        if declaration.name == "multi_distinct_count" {
            let alternate = declaration.for_variant_count_keys();
            let mut variant = overloads[0].clone();
            variant.identity =
                FunctionOverloadId::try_new(alternate.overload()).map_err(|error| {
                    FunctionCatalogError::InvalidStableIdentity {
                        subject: "builtin Variant count DISTINCT overload",
                        value: error.to_string().into(),
                    }
                })?;
            variant.argument_pattern = alternate.signature.into();
            variant.aggregate = Some(AggregateBindingDeclaration {
                state_argument_contract: builtin_aggregate_state_argument_contract(
                    alternate.operation(),
                ),
                intermediate_pattern: "derived".into(),
                state_format: AggregateStateFormatIdentity::try_new(alternate.state_format())
                    .map_err(|error| FunctionCatalogError::InvalidStableIdentity {
                        subject: "builtin Variant count DISTINCT state format",
                        value: error.to_string().into(),
                    })?,
            });
            overloads.push(variant);
        }
        let binding_declaration =
            FunctionBindingDeclaration::try_new(function_id, FunctionKind::Aggregate, overloads)
                .map_err(|error| FunctionCatalogError::InvalidStableIdentity {
                    subject: "builtin aggregate binding declaration",
                    value: error.to_string().into(),
                })?;
        let binding_declaration = if public.is_empty() {
            binding_declaration
        } else {
            binding_declaration
                .with_public_signatures(public)
                .map_err(public_signature_error)?
        };
        // One resolver in both roles: it answers binding questions and it is
        // the typed signature contract an aggregate is resolved through.
        let resolver = Arc::new(BuiltinAggregateResolver { declaration });
        if matches!(declaration.name, "array_agg" | "array_agg_distinct") {
            register(super::aggregate_array_owner::definition(
                declaration.name,
                binding_declaration,
                resolver,
            )?)?;
            continue;
        }
        if declaration.name == "listagg" {
            register(super::aggregate_concat_owner::definition(
                declaration.name,
                binding_declaration,
                resolver,
            )?)?;
            continue;
        }
        if declaration.name == "approx_top_k" {
            register(super::aggregate_top_k_owner::definition(
                declaration.name,
                binding_declaration,
                resolver,
            )?)?;
            continue;
        }
        if matches!(declaration.name, "min_n" | "max_n") {
            register(super::aggregate_n_owner::definition(
                declaration.name,
                binding_declaration,
                resolver,
            )?)?;
            continue;
        }
        if matches!(
            declaration.name,
            "percentile_approx" | "percentile_approx_weighted"
        ) {
            register(super::aggregate_approx_percentile_owner::definition(
                declaration.name,
                binding_declaration,
                resolver,
            )?)?;
            continue;
        }
        if declaration.name == "map_agg" {
            register(super::aggregate_map_owner::definition(
                declaration.name,
                binding_declaration,
                resolver,
            )?)?;
            continue;
        }
        if matches!(declaration.name, "max_by" | "min_by") {
            register(super::aggregate_by_owner::definition(
                declaration.name,
                binding_declaration,
                resolver,
            )?)?;
            continue;
        }
        if matches!(
            declaration.name,
            "any_value" | novarocks_scalar_types::JSON_GROUP_REPRESENTATIVE_NAME
        ) {
            register(super::aggregate_any_value_owner::definition(
                declaration.name,
                binding_declaration,
                resolver,
            )?)?;
            continue;
        }
        if declaration.name == "multi_distinct_count" {
            register(super::aggregate_count_distinct_owner::definition(
                declaration.name,
                binding_declaration,
                resolver,
            )?)?;
            continue;
        }
        if matches!(declaration.name, "ndv" | "approx_count_distinct") {
            register(super::aggregate_hll_owner::definition(
                declaration.name,
                binding_declaration,
                resolver,
            )?)?;
            continue;
        }
        if declaration.name == "count" {
            register(super::aggregate_count_owner::definition(
                declaration.name,
                binding_declaration,
                resolver,
            )?)?;
            continue;
        }
        if declaration.name == "sum" {
            register(super::aggregate_sum_owner::definition(
                declaration.name,
                binding_declaration,
                resolver,
            )?)?;
            continue;
        }
        if super::aggregate_extrema_owner::operation(declaration.name).is_some() {
            register(super::aggregate_extrema_owner::definition(
                declaration.name,
                binding_declaration,
                resolver,
            )?)?;
            continue;
        }
        if super::aggregate_distinct_numeric_kernel::operation(declaration.name).is_some() {
            register(super::aggregate_distinct_numeric_owner::definition(
                declaration.name,
                binding_declaration,
                resolver,
            )?)?;
            continue;
        }
        if super::aggregate_basic::operation(declaration.name).is_some() {
            register(super::aggregate_basic_owner::definition(
                declaration.name,
                binding_declaration,
                resolver,
            )?)?;
            continue;
        }
        register(FunctionDefinition::bound_with_owner(
            declaration.name,
            FunctionVisibility::Public,
            binding_declaration,
            crate::FunctionBindingResolverOwner::borrowed(Arc::clone(&resolver)),
            Some(resolver as Arc<dyn crate::AggregateSignatureResolver>),
        )?)?;
    }
    let unnest_declaration = FunctionBindingDeclaration::try_new(
        FunctionId::try_new(BUILTIN_UNNEST_FUNCTION_ID).map_err(|error| {
            FunctionCatalogError::InvalidStableIdentity {
                subject: "builtin table function",
                value: error.to_string().into(),
            }
        })?,
        FunctionKind::Table,
        [FunctionOverloadDeclaration {
            effects: Some(super::table_unnest_owner::effects()),
            semantics: FunctionSemantics {
                volatility: FunctionVolatility::Immutable,
                argument_evaluation: FunctionArgumentEvaluation::Eager,
                failure_behavior: FunctionFailureBehavior::Propagate,
                intrinsic_row_error: novarocks_scalar_types::FunctionIntrinsicRowError::NoRowError,
            },
            identity: FunctionOverloadId::try_new(BUILTIN_UNNEST_OVERLOAD_ID).map_err(|error| {
                FunctionCatalogError::InvalidStableIdentity {
                    subject: "builtin table function overload",
                    value: error.to_string().into(),
                }
            })?,
            argument_pattern: "(Array<T>...)".into(),
            result_pattern: "Relation<T...>".into(),
            aggregate: None,
        }],
    )
    .map_err(|error| FunctionCatalogError::InvalidStableIdentity {
        subject: "builtin table function binding declaration",
        value: error.to_string().into(),
    })?;
    let unnest_signature = FunctionPublicSignature::new("array(T)...", "relation(T...)", "");
    let unnest_id = unnest_declaration.overloads()[0].identity.clone();
    let unnest_declaration = unnest_declaration
        .with_public_signatures([(unnest_id, vec![unnest_signature])])
        .map_err(public_signature_error)?;
    builder.register(super::table_unnest_owner::definition(
        unnest_declaration,
        BuiltinUnnestResolver,
    )?)?;
    Ok(())
}

#[cfg(test)]
pub(crate) fn build_builtin_engine_function_catalog()
-> Result<EngineFunctionCatalog, FunctionCatalogError> {
    let mut builder = EngineFunctionCatalogBuilder::new();
    LegacyBuiltinFunctions.contribute(&mut builder)?;
    builder.seal_bound()
}

#[cfg(test)]
static BUILTIN_ENGINE_FUNCTION_CATALOG: LazyLock<EngineFunctionCatalog> = LazyLock::new(|| {
    build_builtin_engine_function_catalog().expect("builtin engine function catalog must be valid")
});

#[cfg(test)]
pub(crate) fn builtin_engine_function_catalog() -> &'static EngineFunctionCatalog {
    &BUILTIN_ENGINE_FUNCTION_CATALOG
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn original_builtin_state_law_matches_signature_port_declaration_and_selection() {
        use novarocks_scalar_types::AggregateStateArgumentContract;

        let catalog = build_builtin_engine_function_catalog().unwrap();
        for (name, expected) in [
            (
                "count",
                AggregateStateArgumentContract::ValueRootNullabilityIndependent,
            ),
            (
                "min",
                AggregateStateArgumentContract::ValueRootNullabilityIndependent,
            ),
            (
                "max",
                AggregateStateArgumentContract::ValueRootNullabilityIndependent,
            ),
            ("sum", AggregateStateArgumentContract::ExactSignature),
        ] {
            let args = [value_argument(DataType::Int64, true, None)];
            let binding = catalog
                .resolve_bound_user(
                    name,
                    FunctionKind::Aggregate,
                    FunctionBindingRequest {
                        expected_result_type: None,
                        arguments: &args,
                        logical_argument_count: 1,
                    },
                    crate::binding_test_control(),
                )
                .unwrap();
            let definition = catalog.definition_by_id(&binding.function_id).unwrap();
            let overload = AggregateOverloadIdentity::from(&binding.selected.overload);
            let original = definition.aggregate_resolver.as_ref().unwrap();
            assert_eq!(
                original.state_argument_contract(&overload).unwrap(),
                expected
            );
            assert_eq!(
                binding
                    .selected
                    .aggregate
                    .as_ref()
                    .unwrap()
                    .state_argument_contract,
                expected
            );
            let declared = definition
                .binding_declaration()
                .unwrap()
                .overloads()
                .iter()
                .find(|candidate| candidate.identity == binding.selected.overload)
                .unwrap();
            assert_eq!(
                declared.aggregate.as_ref().unwrap().state_argument_contract,
                expected
            );
            let foreign = AggregateOverloadIdentity::try_new("test/foreign-state-law/v1").unwrap();
            assert!(matches!(
                original.state_argument_contract(&foreign),
                Err(FunctionResolutionError::BadSignature(_))
            ));
        }
    }

    fn value_argument(
        data_type: DataType,
        nullable: bool,
        constant: Option<crate::ConstantValue>,
    ) -> FunctionArgument {
        FunctionArgument::Value {
            value_type: FunctionValueType::from_legacy_declared_projection(data_type, nullable),
            constant,
        }
    }

    #[test]
    fn rounding_catalogue_checks_shared_carrier_grammar_before_cast_authoring() {
        let field = |ty, nullable| Arc::new(arrow_schema::Field::new("v", ty, nullable));
        let error = arrow_schema::UnionFields::try_new(
            [7, 7],
            [field(DataType::Float64, true), field(DataType::Utf8, true)],
        )
        .unwrap_err();
        assert_eq!(
            error.to_string(),
            "Invalid argument error: duplicate type id: 7"
        );
        // The real shared-carrier gate is still exercised below, including
        // an invalid unselected child under valid public Union identities.
        let invalid_sources = [
            DataType::Decimal128(0, 0),
            DataType::Decimal256(77, 0),
            DataType::Dictionary(Box::new(DataType::Float64), Box::new(DataType::Float64)),
            DataType::RunEndEncoded(field(DataType::Int32, true), field(DataType::Float64, true)),
            // Even an unselected child is required to be a valid carrier.
            DataType::Union(
                [
                    (7, field(DataType::Float64, true)),
                    (1, field(DataType::Decimal128(0, 0), true)),
                ]
                .into_iter()
                .collect(),
                arrow_schema::UnionMode::Dense,
            ),
        ];
        for source in invalid_sources {
            assert!(
                FunctionValueType::try_from_legacy_declared_projection(
                    source,
                    true,
                    ValueLogicalType::Physical
                )
                .is_err()
            );
        }
    }

    #[test]
    fn exact_table_binding_freezes_unnest_relation_columns() {
        let catalog = build_builtin_engine_function_catalog().expect("builtin catalog");
        let list = DataType::List(Arc::new(arrow_schema::Field::new(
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
                crate::binding_test_control(),
            )
            .expect("UNNEST binding");
        assert_eq!(binding.function_id.as_str(), BUILTIN_UNNEST_FUNCTION_ID);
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
                crate::binding_test_control(),
            )
            .expect("exact installed table binding");
        assert_eq!(
            binding.selected.argument_types.as_ref(),
            &[FunctionArgumentType::Value(
                FunctionValueType::from_legacy_declared_projection(list, false)
            )]
        );
        assert_eq!(
            binding.selected.result_type,
            FunctionResultType::Relation(
                novarocks_scalar_types::FunctionParameterTypes::from_pure_boxed(
                    vec![FunctionValueType::new(DataType::Int64, true)].into_boxed_slice()
                )
            )
        );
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
            crate::binding_test_control(),
        )
        .expect("count star resolves");
        assert_eq!(
            resolved.overload.as_str(),
            "builtin.aggregate/count/derived-v1"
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
                crate::binding_test_control()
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
                crate::binding_test_control()
            ),
            Err(FunctionResolutionError::UnknownFunction)
        );

        let std_user = resolve_bound_aggregate(
            &catalog,
            "std",
            &[DataType::Int64],
            &[DataType::Int64],
            false,
            crate::binding_test_control(),
        );
        assert_eq!(std_user, Err(FunctionResolutionError::HiddenFunction));
        let std_trusted = resolve_bound_aggregate(
            &catalog,
            "std",
            &[DataType::Int64],
            &[DataType::Int64],
            true,
            crate::binding_test_control(),
        )
        .expect("std alias resolves for trusted planning");
        assert_eq!(
            std_trusted.overload.as_str(),
            "builtin.aggregate/std/derived-v1"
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
                crate::binding_test_control()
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
                crate::binding_test_control(),
            )
            .expect("selected array_agg overload accepts one physical ORDER BY channel");
        assert_eq!(
            resolved.selected.overload.as_str(),
            "builtin.aggregate/array_agg/derived-v1"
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
                crate::binding_test_control()
            ),
            Err(FunctionResolutionError::NoMatchingSignature { .. })
                | Err(FunctionResolutionError::BadSignature(_))
        ));
    }

    #[test]
    fn distinct_count_binds_only_through_its_internal_identity() {
        use crate::aggregate_types::DistinctAggregate;

        let catalog = build_builtin_engine_function_catalog().expect("builtin catalog");
        let types = [DataType::Int64, DataType::Utf8, DataType::Boolean];
        let arguments = types.map(|data_type| FunctionArgument::Value {
            value_type: FunctionValueType::new(data_type, true),
            constant: None,
        });
        let request = FunctionBindingRequest {
            expected_result_type: None,
            logical_argument_count: arguments.len(),
            arguments: &arguments,
        };
        let control = crate::binding_test_control();
        let distinct = catalog
            .resolve_distinct_aggregate(DistinctAggregate::Count, request, control)
            .expect("multi-column DISTINCT count resolves");
        assert_eq!(distinct.logical_argument_count, 3);
        assert_eq!(
            distinct.function_id.as_str(),
            "builtin.aggregate/multi_distinct_count/v1"
        );
        let state = distinct.selected.aggregate.unwrap();
        assert_eq!(state.intermediate_type.data_type(), &DataType::Binary);
        assert_eq!(
            state.state_format.as_str(),
            "novarocks/multi_distinct_count/state-v1"
        );
        assert!(matches!(
            catalog.resolve_bound_user(
                "multi_distinct_count",
                FunctionKind::Aggregate,
                request,
                control
            ),
            Err(FunctionBindingError::HiddenFunction)
        ));
        let empty = FunctionBindingRequest {
            expected_result_type: None,
            logical_argument_count: 0,
            arguments: &[],
        };
        assert!(matches!(
            catalog.resolve_distinct_aggregate(DistinctAggregate::Count, empty, control),
            Err(FunctionBindingError::NoMatchingOverload)
        ));
    }
}

#[cfg(test)]
pub(super) fn ndv_invocation_data_test_catalog() -> EngineFunctionCatalog {
    let original = build_builtin_engine_function_catalog().unwrap();
    let mut builder = EngineFunctionCatalogBuilder::new();
    for declaration in builtin_aggregate_declarations()
        .into_iter()
        .filter(|item| matches!(item.name, "ndv" | "approx_count_distinct"))
    {
        let raw = original
            .definition(declaration.name, FunctionKind::Aggregate)
            .unwrap()
            .binding_declaration()
            .unwrap();
        let binding = FunctionBindingDeclaration::try_new(
            raw.function_id().clone(),
            raw.kind(),
            raw.overloads().iter().cloned().map(|mut overload| {
                overload.effects = Some(super::aggregate_hll_owner::effects());
                overload
            }),
        )
        .unwrap();
        let resolver = Arc::new(BuiltinAggregateResolver { declaration });
        builder
            .register(
                super::aggregate_hll_owner::definition(declaration.name, binding, resolver)
                    .unwrap(),
            )
            .unwrap();
    }
    builder.seal().unwrap()
}

// Test-only attachment to the original immutable binding and resolver authors.
#[cfg(test)]
pub(super) fn map_agg_private_catalog_for_test() -> EngineFunctionCatalog {
    let catalogue = build_builtin_engine_function_catalog().unwrap();
    let original = catalogue
        .definition("map_agg", FunctionKind::Aggregate)
        .unwrap()
        .binding_declaration()
        .unwrap();
    let declaration = FunctionBindingDeclaration::try_new(
        original.function_id().clone(),
        original.kind(),
        original.overloads().iter().cloned().map(|mut overload| {
            overload.effects = Some(super::aggregate_map_owner::effects());
            overload
        }),
    )
    .unwrap();
    let declaration_source = builtin_aggregate_declarations()
        .into_iter()
        .find(|declaration| declaration.name == "map_agg")
        .unwrap();
    let resolver = Arc::new(BuiltinAggregateResolver {
        declaration: declaration_source,
    });
    let mut builder = EngineFunctionCatalogBuilder::new();
    builder
        .register(super::aggregate_map_owner::definition("map_agg", declaration, resolver).unwrap())
        .unwrap();
    builder.seal_bound().unwrap()
}

/// Existing test entry delegates to the same installed public BY owners.
#[cfg(any(test, novarocks_dev_controls))]
pub fn by_window_private_test_catalog() -> EngineFunctionCatalog {
    let mut builder = EngineFunctionCatalogBuilder::new();
    LegacyBuiltinFunctions.contribute(&mut builder).unwrap();
    builder.seal_bound().unwrap()
}

#[cfg(test)]
mod aggregate_recipe_tests {
    use super::*;
    use novarocks_scalar_types::{CompileControlError, CompilePhase, ValueKind};
    struct Control;
    impl PureCompileControl for Control {
        fn checkpoint(&self, _: CompilePhase, _: u32) -> Result<(), CompileControlError> {
            Ok(())
        }
    }
    fn value(ty: FunctionValueType) -> FunctionArgument {
        FunctionArgument::Value {
            value_type: ty,
            constant: None,
        }
    }
    #[test]
    fn ordered_array_result_and_topk_preserve_complete_nominal_argument_children() {
        let json = FunctionValueType::try_with_logical_type(
            DataType::LargeBinary,
            false,
            ValueLogicalType::Json,
        )
        .unwrap();
        let args = [
            value(json.clone()),
            value(FunctionValueType::new(DataType::Int64, false)),
        ];
        let request = FunctionBindingRequest {
            arguments: &args,
            logical_argument_count: 1,
            expected_result_type: None,
        };
        let resolver = BuiltinAggregateResolver {
            declaration: AggregateDeclaration::exact("array_agg", 1, "fixture"),
        };
        let selected = resolver.resolve(request, &Control).unwrap();
        resolver
            .validate_selected(&selected, request, &Control)
            .unwrap();
        assert!(selected.aggregate.is_none());
        let FunctionResultType::Scalar(output) = &selected.result_type else {
            panic!("array_agg selects a scalar result");
        };
        let ValueKind::List(item) = output.value_type().kind() else {
            panic!("ordered array_agg selects a list");
        };
        assert_eq!(item.domain(), Some(ValueLogicalType::Json));
        assert!(item.nullable());
        let source = declared_list(&json, false).unwrap();
        let args = [value(source)];
        let request = FunctionBindingRequest {
            arguments: &args,
            logical_argument_count: 1,
            expected_result_type: None,
        };
        let resolver = BuiltinAggregateResolver {
            declaration: AggregateDeclaration::ranged("approx_top_k", 1, 3, "fixture"),
        };
        let selected = resolver.resolve(request, &Control).unwrap();
        resolver
            .validate_selected(&selected, request, &Control)
            .unwrap();
        let FunctionResultType::Scalar(output) = &selected.result_type else {
            panic!("scalar result");
        };
        let ValueKind::List(row) = output.value_type().kind() else {
            panic!("list result");
        };
        let ValueKind::Struct(fields) = row.kind() else {
            panic!("ranked row");
        };
        let ValueKind::List(item) = fields[0].value_type().kind() else {
            panic!("complete list argument");
        };
        assert_eq!(item.domain(), Some(ValueLogicalType::Json));
    }
    #[test]
    fn aggregate_replay_rejects_nominal_and_nested_nullability_drift() {
        let json = FunctionValueType::try_with_logical_type(
            DataType::LargeBinary,
            true,
            ValueLogicalType::Json,
        )
        .unwrap();
        let args = [
            value(json.clone()),
            value(FunctionValueType::new(DataType::Int64, false)),
        ];
        let request = FunctionBindingRequest {
            arguments: &args,
            logical_argument_count: 1,
            expected_result_type: None,
        };
        let resolver = BuiltinAggregateResolver {
            declaration: AggregateDeclaration::exact("array_agg", 1, "fixture"),
        };
        let mut selected = resolver.resolve(request, &Control).unwrap();
        resolver
            .validate_selected(&selected, request, &Control)
            .unwrap();
        let erased = [
            value(FunctionValueType::new(DataType::LargeBinary, true)),
            value(FunctionValueType::new(DataType::Int64, false)),
        ];
        let drift = FunctionBindingRequest {
            arguments: &erased,
            logical_argument_count: 1,
            expected_result_type: None,
        };
        let other = resolver.resolve(drift, &Control).unwrap();
        selected.result_type = other.result_type;
        assert!(
            resolver
                .validate_selected(&selected, request, &Control)
                .is_err()
        );
        let output = FunctionValueType::try_from_value(
            novarocks_scalar_types::ValueTypeRef::try_new(
                ValueKind::List(json.with_nullable(false).unwrap().value_type().clone()),
                true,
                novarocks_scalar_types::ValueTypeStorageLifetime::pure(),
            )
            .unwrap(),
            novarocks_scalar_types::ValueLayout::try_new(
                &DataType::List(Arc::new(arrow_schema::Field::new(
                    "item",
                    DataType::LargeBinary,
                    false,
                ))),
                novarocks_scalar_types::ValueTypeStorageLifetime::pure(),
            )
            .unwrap(),
        )
        .unwrap();
        let mut selected = resolver.resolve(request, &Control).unwrap();
        selected.result_type = FunctionResultType::Scalar(output);
        assert!(
            resolver
                .validate_selected(&selected, request, &Control)
                .is_err()
        );
    }
}

/// Test-only loan of actual installed COUNT metadata and its resolver author.
/// This adds no alternate binding rules or production registration path.
#[cfg(test)]
pub(super) fn count_compile_owner_parts_for_test()
-> (FunctionBindingDeclaration, Arc<BuiltinAggregateResolver>) {
    let catalog = build_builtin_engine_function_catalog().unwrap();
    let original = catalog
        .definition("count", FunctionKind::Aggregate)
        .unwrap()
        .binding_declaration()
        .unwrap();
    let binding = FunctionBindingDeclaration::try_new(
        original.function_id().clone(),
        original.kind(),
        original.overloads().iter().cloned(),
    )
    .unwrap();
    let declaration = builtin_aggregate_declarations()
        .into_iter()
        .find(|declaration| declaration.name == "count")
        .unwrap();
    (binding, Arc::new(BuiltinAggregateResolver { declaration }))
}

/// Test-only original installed NDV metadata and the real binding author.
/// This lends no alternate selection rules or runtime HLL state capability.
#[cfg(test)]
pub(super) fn ndv_compile_owner_parts_for_test(
    name: &str,
) -> (FunctionBindingDeclaration, Arc<BuiltinAggregateResolver>) {
    assert!(matches!(name, "ndv" | "approx_count_distinct"));
    let catalog = build_builtin_engine_function_catalog().unwrap();
    let original = catalog
        .definition(name, FunctionKind::Aggregate)
        .unwrap()
        .binding_declaration()
        .unwrap();
    let binding = FunctionBindingDeclaration::try_new(
        original.function_id().clone(),
        original.kind(),
        original.overloads().iter().cloned(),
    )
    .unwrap();
    let declaration = builtin_aggregate_declarations()
        .into_iter()
        .find(|declaration| declaration.name == name)
        .unwrap();
    (binding, Arc::new(BuiltinAggregateResolver { declaration }))
}
