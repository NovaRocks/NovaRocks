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

use std::sync::{Arc, LazyLock};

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

use super::binding_control::{self, ScalarCarriers, ScalarTypes};
use super::intrinsic::{BuiltinDisposition, builtin_disposition};
use super::resolver::ResolveError;
use super::scalar_construction::{borrow_creator, with_binding_creation};
#[cfg(test)]
use super::signature::declared_list;
#[cfg(test)]
use super::signature::declared_map;
use super::string_binary::TrinoByteOp;
use super::{registry, resolver};
use crate::{FunctionBindingCreationFailure, FunctionVolatility};
use novarocks_type_contract::{CompileCheckpoints, PureCompileControl, ValueLogicalType};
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
        overload: AggregateOverloadIdentity::try_new(binding.selected.overload.as_str())
            .map_err(|error| FunctionResolutionError::BadSignature(error.to_string()))?,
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
        novarocks_type_contract::CompilePhase::FunctionSpecialization,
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
                FunctionResolutionError::NoMatchingSignature {
                    candidates: 1,
                    binding_enforced: true,
                }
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
            return Err(FunctionResolutionError::NoMatchingSignature {
                candidates: 1,
                binding_enforced: true,
            });
        }
        self.resolve_update_signature(&builtin_overload_identity(declaration)?, argument_types)
    }

    fn supports_ordered_update_channels(&self) -> bool {
        builtin_supports_ordered_update_channels(self.declaration.name)
    }

    fn state_argument_contract(
        &self,
        selected_overload: &AggregateOverloadIdentity,
    ) -> Result<novarocks_type_contract::AggregateStateArgumentContract, FunctionResolutionError>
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
) -> novarocks_type_contract::AggregateStateArgumentContract {
    use novarocks_type_contract::AggregateStateArgumentContract;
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
    builtin_aggregate_output_nullable(name)
}

fn builtin_supports_ordered_update_channels(name: &str) -> bool {
    matches!(
        name,
        "array_agg" | "array_agg_distinct" | "group_concat" | "string_agg" | "listagg"
    )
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
    AggregateOverloadIdentity::try_new(declaration.overload())
        .map_err(|error| FunctionResolutionError::BadSignature(error.to_string()))
}

const INTERNAL_ONE_ARG_AGGREGATES: &[&str] = &[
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

// These generic declarations still freeze an exact installed input domain.
// Unsupported types must fail binding, before an optimizer can remove the call.
fn validate_builtin_selected_domain(
    name: &str,
    arguments: ScalarCarriers<'_>,
    work: &mut CompileCheckpoints<'_>,
) -> Result<(), FunctionBindingError> {
    let shape = match name {
        "zip" => {
            (2..=5).contains(&arguments.len())
                && observed_all(
                    arguments.iter(),
                    |ty| matches!(ty, DataType::List(_) | DataType::Null),
                    work,
                )?
        }
        "array_intersect" => {
            arguments.len() == 2
                && observed_all(
                    arguments.iter(),
                    |ty| matches!(ty, DataType::List(_) | DataType::Null),
                    work,
                )?
        }
        "map_entries" => arguments.len() == 1 && matches!(&arguments[0], DataType::Map(_, _)),
        "flatten" => {
            arguments.len() == 1
                && match &arguments[0] {
                    DataType::Null => true,
                    DataType::List(outer) => {
                        matches!(outer.data_type(), DataType::List(_) | DataType::Null)
                    }
                    _ => false,
                }
        }
        _ => true,
    };
    if !shape {
        return Err(FunctionBindingError::NoMatchingOverload);
    }
    Ok(())
}

/// Existing MV state channels require a declared carrier at the source.
/// A signature's generic UNKNOWN matching and integer widening cannot
/// supply the serialized state or its scale.
fn validate_mv_state_arguments(
    function: &FunctionId,
    arguments: &[FunctionArgument],
    work: &mut CompileCheckpoints<'_>,
) -> Result<(), FunctionBindingError> {
    let value = |ordinal| match arguments.get(ordinal) {
        Some(FunctionArgument::Value { value_type, .. }) => Some(value_type.data_type()),
        _ => None,
    };
    let binary_count = match function.as_str() {
        "builtin.scalar/mv_group_row_id/v1" => {
            return if arguments.is_empty() {
                Err(FunctionBindingError::NoMatchingOverload)
            } else {
                Ok(())
            };
        }
        "builtin.scalar/state_all_zero/v1" => {
            work.step()?;
            return if matches!(
                value(0),
                Some(DataType::Binary | DataType::LargeBinary | DataType::Int64)
            ) {
                Ok(())
            } else {
                Err(FunctionBindingError::NoMatchingOverload)
            };
        }
        "builtin.scalar/avg_state_visible/v1" => {
            work.step()?;
            if arguments.len() >= 3 && value(2) != Some(&DataType::Int64) {
                return Err(FunctionBindingError::NoMatchingOverload);
            }
            2
        }
        "builtin.scalar/count_state_union/v1"
        | "builtin.scalar/count_distinct_state_union/v1"
        | "builtin.scalar/approx_count_distinct_state_union/v1"
        | "builtin.scalar/avg_state_union/v1"
        | "builtin.scalar/sum_state_union/v1"
        | "builtin.scalar/min_state_union/v1"
        | "builtin.scalar/max_state_union/v1"
        | "builtin.scalar/bool_or_state_union/v1"
        | "builtin.scalar/bool_and_state_union/v1" => 2,
        "builtin.scalar/count_state_visible/v1"
        | "builtin.scalar/count_distinct_state_visible/v1"
        | "builtin.scalar/approx_count_distinct_state_visible/v1"
        | "builtin.scalar/sum_state_visible/v1"
        | "builtin.scalar/min_state_visible/v1"
        | "builtin.scalar/max_state_visible/v1"
        | "builtin.scalar/bool_or_state_visible/v1"
        | "builtin.scalar/bool_and_state_visible/v1" => 1,
        _ => return Ok(()),
    };
    for ordinal in 0..binary_count {
        work.step()?;
        if !matches!(
            value(ordinal),
            Some(DataType::Binary | DataType::LargeBinary)
        ) {
            return Err(FunctionBindingError::NoMatchingOverload);
        }
    }
    Ok(())
}

pub(crate) struct BuiltinScalarResolver {
    function_id: FunctionId,
    canonical_name: Box<str>,
    overloads: Box<[FunctionOverloadId]>,
}

fn builtin_scalar_function_id(
    name: &str,
    kind: FunctionKind,
) -> Result<FunctionId, FunctionCatalogError> {
    let family = if kind == FunctionKind::Window {
        "window"
    } else {
        "scalar"
    };
    let value = format!("builtin.{family}/{name}/v1");
    FunctionId::try_new(&value).map_err(|_| FunctionCatalogError::InvalidStableIdentity {
        subject: "builtin scalar function",
        value: value.into(),
    })
}

fn builtin_scalar_overload_id(
    name: &str,
    canonical_signature: &str,
    kind: FunctionKind,
) -> Result<FunctionOverloadId, FunctionCatalogError> {
    let family = if kind == FunctionKind::Window {
        "window"
    } else {
        "scalar"
    };
    let value = format!("builtin.{family}/{name}/{canonical_signature}");
    FunctionOverloadId::try_new(&value).map_err(|_| FunctionCatalogError::InvalidStableIdentity {
        subject: "builtin scalar overload",
        value: value.into(),
    })
}

fn builtin_scalar_semantics(name: &str) -> FunctionSemantics {
    let argument_evaluation = match name {
        "case" | "coalesce" | "if" | "ifnull" | "nullif" | "nvl" | "try" => {
            FunctionArgumentEvaluation::ShortCircuit
        }
        _ => FunctionArgumentEvaluation::Eager,
    };
    FunctionSemantics {
        volatility: builtin_function_volatility(name),
        argument_evaluation,
        failure_behavior: FunctionFailureBehavior::Propagate,
        intrinsic_row_error: match builtin_disposition(name) {
            Some(BuiltinDisposition::InstalledScalar(fact)) => fact,
            Some(BuiltinDisposition::WindowBoundary) => {
                novarocks_type_contract::FunctionIntrinsicRowError::NotRowEvaluated
            }
            _ => unreachable!("only explicitly admitted builtin implementations have semantics"),
        },
    }
}

fn scalar_result_nullable(
    name: &str,
    request: FunctionBindingRequest<'_>,
    work: &mut CompileCheckpoints<'_>,
) -> Result<bool, FunctionBindingError> {
    let value_nullable = |index: usize| match request.arguments.get(index) {
        Some(FunctionArgument::Value { value_type, .. }) => value_type.nullable(),
        Some(FunctionArgument::Lambda { result_type, .. }) => result_type.nullable(),
        Some(FunctionArgument::CandidateGroup { .. }) | None => false,
    };
    if name == crate::variant_value::access::SUBSCRIPT
        && let Some(FunctionArgument::Value { value_type, .. }) = request.arguments.get(1)
        && matches!(
            value_type.data_type(),
            DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64
        )
    {
        return Ok(value_nullable(0) || value_nullable(1));
    }
    let first_value = match request.arguments.first() {
        Some(FunctionArgument::Value { value_type, .. }) => Some(value_type),
        _ => None,
    };
    scalar_result_nullable_from_types(
        name,
        request.logical_argument_count,
        first_value,
        value_nullable,
        work,
    )
}

/// The original nullability author over already-authored type facts. Neither
/// adapter constructs constant facts or evaluates data to supply these loans.
fn scalar_result_nullable_from_types(
    name: &str,
    logical_argument_count: usize,
    first_value: Option<&FunctionValueType>,
    value_nullable: impl Fn(usize) -> bool,
    work: &mut CompileCheckpoints<'_>,
) -> Result<bool, FunctionBindingError> {
    Ok(match name {
        name if let Some(operation) = super::json_sql::JsonFunction::from_name(name) => {
            !operation.constructs()
                && (operation.null_on_error()
                    || first_value.is_some_and(FunctionValueType::nullable))
        }
        // Invalid JSON and integer negation overflow are required Data failures.
        "__json_canonical_key" | super::negation_owner::NAME => {
            first_value.is_some_and(FunctionValueType::nullable)
        }
        crate::variant_value::access::SUBSCRIPT => true,
        crate::variant_value::access::IS_NULL => value_nullable(0),
        super::array_element_at_owner::SUBSCRIPT_NAME => {
            let child_nullable = first_value
                .and_then(|list| list.value_type().child_type_at(0))
                .is_none_or(|item| item.nullable());
            child_nullable
                || nullable_arguments(0..logical_argument_count, false, &value_nullable, work)?
        }
        super::like_escape_owner::BOOLEAN_NOT | super::like_escape_owner::LIKE => {
            nullable_arguments(0..logical_argument_count, false, &value_nullable, work)?
        }
        // FIELD returns zero for NULL or absence, and a non-NULL first-match index otherwise.
        // A NULL predicate fails the assertion; successful evaluations are true.
        "assert_true"
        | "typeof"
        | "mv_group_row_id"
        | "state_all_zero"
        | "count_state_visible"
        | "count_distinct_state_visible"
        | "approx_count_distinct_state_visible"
        | "count_state_union"
        | "count_distinct_state_union"
        | "approx_count_distinct_state_union"
        | "avg_state_union"
        | "sum_state_union"
        | "min_state_union"
        | "max_state_union"
        | "bool_or_state_union"
        | "bool_and_state_union" => false,
        // These four decide their own result from the branches they choose
        // between, so their nullability really is their arguments'.
        "coalesce" | "ifnull" | "nvl" => {
            nullable_arguments(0..logical_argument_count, true, &value_nullable, work)?
        }
        "repeat" => value_nullable(1),
        "if" => nullable_arguments(1..logical_argument_count, false, &value_nullable, work)?,
        "case" => nullable_arguments(
            (1..logical_argument_count).step_by(2),
            false,
            &value_nullable,
            work,
        )?,
        // A function that is total -- one that answers for every value of
        // its declared argument types -- passes its arguments' nullability
        // through. Everything else is nullable.
        name if TOTAL_SCALAR_FUNCTIONS.contains(&name)
            || TrinoByteOp::from_name(name).is_some()
            || matches!(
                name,
                "url_encode"
                    | "url_decode"
                    | "regexp_count"
                    | "regexp_position"
                    | "regexp_extract_all"
                    | "regexp_replace"
            ) =>
        {
            nullable_arguments(0..logical_argument_count, false, &value_nullable, work)?
        }
        _ => true,
    })
}

/// Scalar functions that answer for every value of their argument types, and
/// so return NULL only where an argument was already NULL.
///
/// This used to be stated the other way round: results were non-null unless
/// the function appeared on a list of exceptions. But a scalar function in
/// this engine returns NULL for any input outside its domain -- an unparsable
/// bitmap, a decimal that overflows, a string operation whose result is too
/// long, `substring_index(s, d, 0)`, a time before zero -- and that describes
/// most of the string, date and bitmap families rather than a handful of
/// names. An exception list of that shape could never be finished, and every
/// name missing from it was a column the planner promised could not be null
/// and then filled with nulls.
///
/// Stated this way each entry is a claim someone made deliberately, and being
/// wrong about a name that is *absent* costs only an optimization. The
/// aggregate side already defaults the same way.
const TOTAL_SCALAR_FUNCTIONS: &[&str] = &[
    // Sign manipulation answers for every number it accepts; overflow is an
    // error here, not a null.
    "abs",
    "sign",
    "ceil",
    "ceiling",
    "floor",
    "log",
    "ln",
    "log2",
    "log10",
    "sqrt",
    "cbrt",
    "exp",
    "sin",
    "cos",
    "tan",
    "asin",
    "acos",
    "atan",
    "atan2",
    "radians",
    "degrees",
    "pow",
    "power",
    "pi",
    "e",
    "rand",
    "random",
    "euclidean_distance",
    // Measuring a string cannot fail.
    "length",
    "bar",
    "width_bucket",
    "strpos",
    // Case folding is defined for every string.
    "lcase",
    "lower",
    "ucase",
    "upper",
    // A null test is the one thing that is never null.
    "isnull",
];

pub(super) fn binding_resolution_error(error: ResolveError) -> FunctionBindingError {
    match error {
        ResolveError::UnknownFunction => FunctionBindingError::UnknownFunction,
        ResolveError::HiddenFunction => FunctionBindingError::HiddenFunction,
        ResolveError::NoMatchingSignature { .. } => FunctionBindingError::NoMatchingOverload,
        ResolveError::AmbiguousSignature { .. } => FunctionBindingError::AmbiguousOverload,
        ResolveError::Control(error) => FunctionBindingError::Control(error),
        ResolveError::BadSignature(message) => FunctionBindingError::InvalidBinding(message.into()),
        ResolveError::ResultType(error) => FunctionBindingError::ValueType(error),
    }
}

fn builtin_fixed_result_domain(function_id: &FunctionId) -> Option<ValueLogicalType> {
    if let Some(name) = function_id
        .as_str()
        .strip_prefix("builtin.scalar/")
        .and_then(|identity| identity.strip_suffix("/v1"))
        && let Some(operation) = super::json_sql::JsonFunction::from_name(name)
    {
        return operation.returns_json().then_some(ValueLogicalType::Json);
    }
    match function_id.as_str() {
        "builtin.scalar/json_query/v1" => Some(ValueLogicalType::Json),
        "builtin.scalar/hll_hash/v1" => Some(ValueLogicalType::Hll),
        "builtin.scalar/to_bitmap/v1"
        | "builtin.scalar/bitmap_or/v1"
        | "builtin.scalar/bitmap_xor/v1"
        | "builtin.scalar/bitmap_andnot/v1"
        | "builtin.scalar/bitmap_intersect/v1"
        | "builtin.scalar/bitmap_from_string/v1"
        | "builtin.scalar/bitmap_empty/v1"
        | "builtin.scalar/bitmap_and/v1"
        | "builtin.scalar/bitmap_from_binary/v1"
        | "builtin.scalar/sub_bitmap/v1"
        | "builtin.scalar/bitmap_subset_limit/v1"
        | "builtin.scalar/bitmap_subset_in_range/v1" => Some(ValueLogicalType::Bitmap),
        "builtin.scalar/percentile_hash/v1" | "builtin.scalar/percentile_empty/v1" => {
            Some(ValueLogicalType::Percentile)
        }
        _ => None,
    }
}

struct FixedScalarResultDecision<'a> {
    source: Option<&'a FunctionValueType>,
    exact_physical: Option<DataType>,
    domain: Option<ValueLogicalType>,
    nullable: bool,
}
impl FixedScalarResultDecision<'_> {
    fn materialize(
        &self,
        result: FunctionValueType,
    ) -> Result<FunctionValueType, FunctionBindingError> {
        self.materialize_with_construction(
            result,
            &mut super::scalar_construction::ScalarConstruction::<std::convert::Infallible>::new(
                novarocks_type_contract::ValueTypeStorageLifetime::pure(),
                None,
            ),
        )
        .map_err(|error| {
            FunctionBindingError::InvalidBinding(
                super::scalar_construction::pure_string(error).into(),
            )
        })
    }
    fn materialize_with_construction<E>(
        &self,
        mut result: FunctionValueType,
        creation: &mut super::scalar_construction::ScalarConstruction<'_, E>,
    ) -> Result<FunctionValueType, super::scalar_construction::Failure<E>> {
        if let Some(carrier) = &self.exact_physical {
            return creation.value(carrier.clone(), self.nullable, ValueLogicalType::Physical);
        }
        if let Some(domain) = self.domain {
            result = creation.value(result.data_type().clone(), true, domain)?;
        }
        if let Some(source) = self.source {
            result = source.clone();
        }
        creation.nullable(&result, self.nullable)
    }
    fn matches(
        &self,
        original: super::scalar_type_recipe::ScalarTypeRecipe<'_>,
        actual: &FunctionValueType,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<bool, FunctionBindingError> {
        work.step()?;
        if actual.nullable() != self.nullable {
            return Ok(false);
        }
        if let Some(carrier) = &self.exact_physical {
            return Ok(actual.data_type() == carrier
                && actual.logical_type() == ValueLogicalType::Physical);
        }
        if let Some(source) = self.source {
            return source
                .typed_binding()
                .borrowed()
                .same_physical_binding_ignoring_root_nullability_observed(
                    actual.typed_binding().borrowed(),
                    || work.step().map_err(FunctionBindingError::from),
                );
        }
        if let Some(domain) = self.domain {
            original.matches_nominal_result_observed(
                actual.typed_binding().borrowed(),
                domain,
                work,
            )
        } else {
            original.matches_value_observed(actual.typed_binding().borrowed(), work)
        }
    }
}

impl BuiltinScalarResolver {
    fn overload_index_observed(
        &self,
        overload: &FunctionOverloadId,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<usize, FunctionBindingError> {
        let mut index = None;
        for (ordinal, candidate) in self.overloads.iter().enumerate() {
            work.step()?;
            if candidate == overload {
                index = Some(ordinal);
                break;
            }
        }
        index.ok_or_else(|| {
            FunctionBindingError::InvalidBinding(
                "selected scalar overload is not declared by this function".into(),
            )
        })
    }

    /// Instantiate exactly one declared overload through the original scalar
    /// signature author. Validation and late selection share this same body.
    fn selection_at_overload_observed(
        &self,
        overload: &FunctionOverloadId,
        request: FunctionBindingRequest<'_>,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<FunctionBindingSelection, FunctionBindingError> {
        request_types_with_constants(request, work)?;
        let index = self.overload_index_observed(overload, work)?;
        let argument_types = binding_control::scalar_types(request, work)?;
        work.flush()?;
        let resolved = resolver::resolve_scalar_value_signature_view_at_overload(
            &self.canonical_name,
            index,
            argument_types,
            work.control(),
        )
        .map_err(binding_resolution_error)?;
        self.selection(index, resolved, request, work)
    }

    fn apply_argument_rules(
        &self,
        argument_types: &mut Vec<FunctionValueType>,
        request: FunctionBindingRequest<'_>,
        overload: &FunctionOverloadId,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<(), FunctionBindingError> {
        for _value in argument_types.iter() {
            work.step()?;
        }
        let carriers = ScalarCarriers::from_values(ScalarTypes::from_values(argument_types));
        validate_builtin_selected_domain(&self.canonical_name, carriers, work)?;
        validate_mv_state_arguments(&self.function_id, request.arguments, work)?;
        let name = self.canonical_name.as_ref();
        if let Some(operation) = super::json_sql::JsonFunction::from_name(name) {
            operation.check_arguments(argument_types.iter().map(Some), work)?;
        }
        if matches!(
            name,
            "slice"
                | "reverse"
                | "array_distinct"
                | "array_sort"
                | "array_min"
                | "array_max"
                | "array_join"
        ) && let Some(FunctionArgument::Value { value_type, .. }) = request.arguments.first()
            && matches!(value_type.data_type(), DataType::List(_))
        {
            // These overloads consume the original item declaration. A
            // carrier-only template may widen item nullability or rename it.
            argument_types[0] = value_type.clone();
        }
        if let Some(operation) = super::array_relation_owner::operation(name) {
            let item = argument_types[0]
                .value_type()
                .child_type_at(0)
                .ok_or(FunctionBindingError::NoMatchingOverload)?;
            if operation
                .relation()
                .validate_type_observed(item, |_| work.step())?
                .is_err()
            {
                return Err(FunctionBindingError::UnavailableImplementation(
                    overload.clone(),
                ));
            }
        }
        if name == "array_join" {
            let item = argument_types[0]
                .child_at(0)
                .ok_or(FunctionBindingError::NoMatchingOverload)?;
            work.flush()?;
            super::array_join::ElementCast::bind(&item, work.control()).map_err(|error| {
                use crate::cast::CastPrepareError;
                match error {
                    CastPrepareError::Illegal => FunctionBindingError::OperatorNotFound,
                    CastPrepareError::Unsupported => {
                        FunctionBindingError::UnavailableImplementation(overload.clone())
                    }
                    error => match error.control_error() {
                        Some(control) => FunctionBindingError::Control(control),
                        None => FunctionBindingError::InvalidBinding(error.to_string().into()),
                    },
                }
            })?;
        }
        if super::array_order_owner::operation(name).is_some() {
            if !super::array_order::is_trino_orderable(&argument_types[0], || work.step())? {
                return Err(FunctionBindingError::NoMatchingOverload);
            }
            if !super::array_order::supports(&argument_types[0], || work.step())? {
                return Err(FunctionBindingError::UnavailableImplementation(
                    overload.clone(),
                ));
            }
        }
        if matches!(name, "__map_element_at" | "__map_subscript" | "element_at")
            && let Some(collection) = argument_types.first()
            && let novarocks_type_contract::ValueKind::Map { key, .. } =
                collection.value_type().kind()
            && novarocks_type_contract::KeyRelation::Equal
                .validate_type_observed(key, |_| work.step())?
                .is_err()
        {
            return Err(FunctionBindingError::UnavailableImplementation(
                overload.clone(),
            ));
        }
        match name {
            "contains" | "array_position" | "array_remove" | "contains_sequence"
            | "arrays_overlap" | "concat"
                if name != "concat"
                    || argument_types
                        .iter()
                        .any(|value| matches!(value.data_type(), DataType::List(_))) =>
            {
                for (original, selected) in request.arguments.iter().zip(argument_types.iter()) {
                    let FunctionArgument::Value { value_type, .. } = original else {
                        return Err(FunctionBindingError::NoMatchingOverload);
                    };
                    if !novarocks_type_contract::array_common_coercion_types_valid_observed(
                        value_type,
                        selected,
                        || work.step(),
                    )? {
                        return Err(FunctionBindingError::NoMatchingOverload);
                    }
                }
            }
            super::negation_owner::NAME => {
                // Negation accepts only the original numeric domain and carrier.
                let ([FunctionArgument::Value { value_type, .. }], [target]) =
                    (request.arguments, argument_types.as_slice())
                else {
                    return Err(FunctionBindingError::NoMatchingOverload);
                };
                if !binding_control::exact_type(value_type, target, work)? {
                    return Err(FunctionBindingError::NoMatchingOverload);
                }
            }
            _ => {}
        }
        if matches!(
            self.function_id.as_str(),
            "builtin.scalar/get_json_bool/v1"
                | "builtin.scalar/get_variant_bool/v1"
                | "builtin.scalar/get_json_int/v1"
                | "builtin.scalar/get_variant_int/v1"
                | "builtin.scalar/get_json_double/v1"
                | "builtin.scalar/get_variant_double/v1"
                | "builtin.scalar/get_json_string/v1"
                | "builtin.scalar/get_variant_string/v1"
                | "builtin.scalar/get_json_object/v1"
                | "builtin.scalar/json_query/v1"
                | "builtin.scalar/json_extract/v1"
                | "builtin.scalar/json_exists/v1"
                | "builtin.scalar/json_length/v1"
                | "builtin.scalar/json_keys/v1"
        ) {
            let Some(document) = argument_types.first() else {
                return Err(FunctionBindingError::NoMatchingOverload);
            };
            let admitted = document.data_type() == &DataType::Null
                || match document.logical_type() {
                    ValueLogicalType::Physical => {
                        matches!(
                            document.data_type(),
                            DataType::Utf8 | DataType::Utf8View | DataType::LargeUtf8
                        )
                    }
                    ValueLogicalType::Json | ValueLogicalType::Variant => true,
                    _ => false,
                };
            if !admitted {
                return Err(FunctionBindingError::NoMatchingOverload);
            }
        }

        if self.function_id.as_str() == "builtin.scalar/variant_typeof/v1" {
            let [document] = argument_types.as_slice() else {
                return Err(FunctionBindingError::NoMatchingOverload);
            };
            if !matches!(
                (document.logical_type(), document.data_type()),
                (ValueLogicalType::Json, DataType::LargeBinary)
                    | (ValueLogicalType::Variant, DataType::LargeBinary)
            ) {
                return Err(FunctionBindingError::NoMatchingOverload);
            }
        }

        if matches!(
            self.function_id.as_str(),
            "builtin.scalar/cardinality/v1"
                | "builtin.scalar/map_keys/v1"
                | "builtin.scalar/map_values/v1"
        ) {
            let ([FunctionArgument::Value { value_type, .. }], [target]) =
                (request.arguments, argument_types.as_mut_slice())
            else {
                return Err(FunctionBindingError::NoMatchingOverload);
            };
            // Each sole List/Map signature has independent unconstrained child
            // variables. Counting offsets needs no conversion of those values.
            // Preserve the actual fields and sorted-map fact instead of adding
            // a nested cast merely to regenerate TypeSpec's field template.
            let same_container = value_type.logical_type() == ValueLogicalType::Physical
                && target.logical_type() == ValueLogicalType::Physical
                && matches!(
                    (value_type.data_type(), target.data_type()),
                    (DataType::List(_), DataType::List(_))
                        | (DataType::Map(_, _), DataType::Map(_, _))
                );
            work.step()?;
            if same_container {
                // These two root DataType variants clone one FieldRef Arc;
                // they do not clone the nested field/metadata tree.
                *target = value_type.clone();
                work.step()?;
            }
        }
        Ok(())
    }
    fn result_decision<'a>(
        &self,
        request: FunctionBindingRequest<'a>,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<FixedScalarResultDecision<'a>, FunctionBindingError> {
        let source = if self.canonical_name.as_ref() == super::negation_owner::NAME {
            let Some(FunctionArgument::Value { value_type, .. }) = request.arguments.first() else {
                return Err(FunctionBindingError::NoMatchingOverload);
            };
            Some(value_type)
        } else if matches!(
            self.canonical_name.as_ref(),
            "slice" | "reverse" | "array_distinct" | "array_sort"
        ) {
            request
                .arguments
                .first()
                .and_then(|argument| match argument {
                    FunctionArgument::Value { value_type, .. }
                        if matches!(value_type.data_type(), DataType::List(_)) =>
                    {
                        Some(value_type)
                    }
                    _ => None,
                })
        } else {
            None
        };
        // The hidden JSON equality key has a private Binary result contract.
        let exact_physical = (self.function_id.as_str() == crate::json_canonical::FUNCTION_ID)
            .then_some(DataType::Binary);
        Ok(FixedScalarResultDecision {
            source,
            exact_physical,
            domain: builtin_fixed_result_domain(&self.function_id),
            nullable: scalar_result_nullable(&self.canonical_name, request, work)?,
        })
    }
    fn selection(
        &self,
        index: usize,
        mut resolved: resolver::ResolvedScalarValueSignature,
        request: FunctionBindingRequest<'_>,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<FunctionBindingSelection, FunctionBindingError> {
        if matches!(self.canonical_name.as_ref(), "cosh" | "sinh" | "tanh") {
            return Err(FunctionBindingError::UnavailableImplementation(
                self.overloads[index].clone(),
            ));
        }
        self.apply_argument_rules(
            &mut resolved.argument_types,
            request,
            &self.overloads[index],
            work,
        )?;
        resolved.return_type = self
            .result_decision(request, work)?
            .materialize(resolved.return_type)?;
        binding_control::value_type(&resolved.return_type, work)?;
        let mut argument_types = Vec::with_capacity(resolved.argument_types.len());
        for value in resolved.argument_types {
            work.step()?;
            argument_types.push(FunctionArgumentType::Value(value));
        }
        Ok(FunctionBindingSelection {
            overload: self.overloads[index].clone(),
            argument_types: novarocks_type_contract::FunctionArgumentTypes::from_pure_boxed(
                argument_types.into_boxed_slice(),
            ),
            result_type: FunctionResultType::Scalar(resolved.return_type),
            aggregate: None,
        })
    }
}

impl FunctionBindingResolver for BuiltinScalarResolver {
    fn resolve(
        &self,
        request: FunctionBindingRequest<'_>,
        control: &dyn PureCompileControl,
    ) -> Result<FunctionBindingSelection, FunctionBindingError> {
        binding_control::scope(control, |work| {
            request_types_with_constants(request, work)?;
            let argument_types = binding_control::scalar_types(request, work)?;
            work.flush()?;
            let (index, resolved) = resolver::resolve_scalar_value_signature_view_with_overload(
                &self.canonical_name,
                argument_types,
                work.control(),
            )
            .map_err(binding_resolution_error)?;
            self.selection(index, resolved, request, work)
        })
    }

    fn select_at_overload_observed(
        &self,
        overload: &FunctionOverloadId,
        request: FunctionBindingRequest<'_>,
        control: &dyn PureCompileControl,
    ) -> Result<FunctionBindingSelection, FunctionBindingError> {
        binding_control::scope(control, |work| {
            self.selection_at_overload_observed(overload, request, work)
        })
    }

    fn validate_selected(
        &self,
        selected: &FunctionBindingSelection,
        request: FunctionBindingRequest<'_>,
        control: &dyn PureCompileControl,
    ) -> Result<(), FunctionBindingError> {
        self.validate_selected_with_creation::<std::convert::Infallible>(
            selected, request, None, control,
        )
        .map_err(crate::FunctionBindingCreationFailure::into_pure)
    }
}
impl BuiltinScalarResolver {
    pub(crate) fn validate_selected_with_creator_in<H>(
        &self,
        selected: &FunctionBindingSelection,
        request: FunctionBindingRequest<'_>,
        creation: &mut dyn novarocks_type_contract::ValueSchemaCreationScope<H>,
        control: &dyn PureCompileControl,
    ) -> Result<(), crate::FunctionBindingCreationFailure<H>> {
        self.validate_selected_with_creation(selected, request, Some(creation), control)
    }
    fn validate_selected_with_creation<H>(
        &self,
        selected: &FunctionBindingSelection,
        request: FunctionBindingRequest<'_>,
        mut creation: Option<&mut dyn novarocks_type_contract::ValueSchemaCreationScope<H>>,
        control: &dyn PureCompileControl,
    ) -> Result<(), crate::FunctionBindingCreationFailure<H>> {
        binding_control::created_scope(control, |work| {
            request_types_with_constants(request, work)?;
            let index = self.overload_index_observed(&selected.overload, work)?;
            let argument_types = binding_control::scalar_types(request, work)?;
            work.flush()?;
            let mut decision = match super::scalar_construction::borrow_creator(&mut creation) {
                Some(creation) => resolver::scalar_value_decision_at_overload_with_creator_in(
                    &self.canonical_name,
                    index,
                    argument_types,
                    creation,
                    work.control(),
                )
                .map_err(super::scalar_construction::into_binding_creation)?,
                None => resolver::scalar_value_decision_at_overload(
                    &self.canonical_name,
                    index,
                    argument_types,
                    work.control(),
                )
                .map_err(binding_resolution_error)?,
            };
            self.apply_argument_rules(
                &mut decision.argument_types,
                request,
                &self.overloads[index],
                work,
            )?;
            let result = self.result_decision(request, work)?;
            let mut argument_drift = None;
            let count_matches = decision.argument_types.len() == selected.argument_types.len();
            if count_matches {
                for (index, (expected, actual)) in decision
                    .argument_types
                    .iter()
                    .zip(&selected.argument_types)
                    .enumerate()
                {
                    work.step()?;
                    let FunctionArgumentType::Value(actual) = actual else {
                        argument_drift = Some(index);
                        break;
                    };
                    if !binding_control::exact_type(expected, actual, work)? {
                        argument_drift = Some(index);
                        break;
                    }
                }
            }
            let result_matches = if count_matches && argument_drift.is_none() {
                match &selected.result_type {
                    FunctionResultType::Scalar(actual) => {
                        result.matches(decision.result_recipe(result.nullable), actual, work)?
                    }
                    _ => false,
                }
            } else {
                true
            };
            if count_matches
                && argument_drift.is_none()
                && result_matches
                && selected.aggregate.is_none()
            {
                return Ok(());
            }
            // Preserve the original diagnostic. Error-only result realization,
            // pass authorization and Bindings scratch are explicitly not closed
            // by the successful-path borrowed publication in this checkpoint.
            let differing = if !count_matches {
                format!(
                    "argument count: plan {}, registry {}",
                    selected.argument_types.len(),
                    decision.argument_types.len()
                )
            } else if let Some(ordinal) = argument_drift {
                format!(
                    "argument {ordinal}: plan {:?}, registry {:?}",
                    selected.argument_types[ordinal],
                    FunctionArgumentType::Value(decision.argument_types[ordinal].clone())
                )
            } else if !result_matches {
                let expected = decision.diagnostic_return_type();
                let expected = FunctionResultType::Scalar(
                    super::scalar_construction::with_resolution_creation(
                        super::scalar_construction::borrow_creator(&mut creation),
                        work,
                        |creation| result.materialize_with_construction(expected, creation),
                    )
                    .map_err(super::scalar_construction::into_binding_creation)?,
                );
                format!(
                    "result type: registry {:?}, plan {:?}",
                    expected, selected.result_type
                )
            } else {
                format!(
                    "aggregate state: registry {:?}, plan {:?}",
                    Option::<crate::AggregateBindingSelection>::None,
                    selected.aggregate
                )
            };
            Err(FunctionBindingError::InvalidBinding(
                format!(
                    "selected scalar overload differs from exact registry resolution: {differing}"
                )
                .into(),
            )
            .into())
        })
    }
}

pub(super) const BUILTIN_UNNEST_FUNCTION_ID: &str = "builtin.table/unnest/v1";
pub(super) const BUILTIN_UNNEST_OVERLOAD_ID: &str = "builtin.table/unnest/array-variadic-v1";

pub(super) struct BuiltinUnnestResolver;

fn bind_builtin_unnest_with_creation<H>(
    request: FunctionBindingRequest<'_>,
    original_overload: Option<&FunctionOverloadId>,
    mut creation: Option<&mut dyn novarocks_type_contract::ValueSchemaCreationScope<H>>,
    work: &mut CompileCheckpoints<'_>,
) -> Result<FunctionBindingSelection, crate::FunctionBindingCreationFailure<H>> {
    use super::scalar_construction::{borrow_creator, with_binding_creation};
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
        creation: Option<&mut dyn novarocks_type_contract::ValueSchemaCreationScope<H>>,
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
        creation: &mut dyn novarocks_type_contract::ValueSchemaCreationScope<H>,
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
        creation: Option<&mut dyn novarocks_type_contract::ValueSchemaCreationScope<H>>,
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

const DYNAMIC_SCALAR_FUNCTIONS: &[&str] = &[
    "__array_literal",
    "__array_struct_subfield",
    "__row_field",
    "__struct_subfield",
    "flatten",
    "array_intersect",
    "zip",
    "greatest",
    "least",
    "nullif",
    "map",
    "map_concat",
    "map_entries",
    "named_struct",
    "round",
    "row",
    "truncate",
    "try_variant_get",
    "variant_get",
];

/// Names whose result shape is bound from precise arguments or constants.
pub fn dynamic_scalar_names() -> &'static [&'static str] {
    DYNAMIC_SCALAR_FUNCTIONS
}

pub(crate) struct BuiltinDynamicScalarResolver {
    function_id: FunctionId,
    canonical_name: Box<str>,
    overload: FunctionOverloadId,
    empty_map_overload: Option<FunctionOverloadId>,
}

fn dynamic_argument_data_types_with_creation<H>(
    request: FunctionBindingRequest<'_>,
    work: &mut CompileCheckpoints<'_>,
    creation: Option<&mut dyn novarocks_type_contract::ValueSchemaCreationScope<H>>,
) -> Result<Vec<DataType>, FunctionBindingCreationFailure<H>> {
    with_binding_creation(creation, work, |cx| {
        cx.array::<DataType>(request.arguments.len())
    })?;
    let mut types = Vec::with_capacity(request.arguments.len());
    for argument in request.arguments {
        work.step()?;
        types.push(match argument {
            FunctionArgument::Value { value_type, .. } => value_type.data_type().clone(),
            FunctionArgument::Lambda { result_type, .. } => result_type.data_type().clone(),
            FunctionArgument::CandidateGroup { .. } => {
                return Err(FunctionBindingError::NoMatchingOverload.into());
            }
        });
    }
    Ok(types)
}

/// Direct family entrypoints retain the same exact source gate as the shared
/// catalogue, including constants whose payload is not read by this family.
pub(super) fn request_types_with_constants(
    request: FunctionBindingRequest<'_>,
    work: &mut CompileCheckpoints<'_>,
) -> Result<(), FunctionBindingError> {
    binding_control::request_types(request, work)?;
    for argument in request.arguments {
        constant_source(Some(argument), work)?;
        work.step()?;
    }
    Ok(())
}

pub(super) fn constant_source<'a>(
    argument: Option<&'a FunctionArgument>,
    work: &mut CompileCheckpoints<'_>,
) -> Result<Option<&'a crate::ConstantValue>, FunctionBindingError> {
    match argument {
        Some(FunctionArgument::Value {
            value_type,
            constant: Some(value),
        }) => {
            if !binding_control::exact_type(value_type, value.value_type(), work)? {
                return Err(FunctionBindingError::InvalidBinding(
                    "constant source type differs from its argument type".into(),
                ));
            }
            Ok(Some(value))
        }
        _ => Ok(None),
    }
}

fn utf8_constant<'a>(
    argument: Option<&'a FunctionArgument>,
    work: &mut CompileCheckpoints<'_>,
) -> Result<Option<&'a str>, FunctionBindingError> {
    let Some(value) = constant_source(argument, work)? else {
        return Ok(None);
    };
    work.flush()?;
    let text = value.utf8_observed(
        novarocks_type_contract::CompilePhase::FunctionSpecialization,
        work.control(),
    )?;
    Ok(text)
}

fn struct_field_type(
    data_type: &DataType,
    field_name: &str,
    work: &mut CompileCheckpoints<'_>,
) -> Result<Option<DataType>, FunctionBindingError> {
    let DataType::Struct(fields) = data_type else {
        return Ok(None);
    };
    let ordinal = super::struct_field_resolution::resolve_struct_field_ordinal_observed(
        fields,
        field_name,
        || work.step().map_err(FunctionBindingError::Control),
    )?
    .ok_or_else(|| {
        FunctionBindingError::InvalidBinding(
            format!("struct field '{field_name}' does not exist").into(),
        )
    })?;
    Ok(Some(fields[ordinal].data_type().clone()))
}

pub(super) fn array_struct_subfield_ordinal(
    request: FunctionBindingRequest<'_>,
    work: &mut CompileCheckpoints<'_>,
) -> Result<usize, FunctionBindingError> {
    let name = utf8_constant(request.arguments.get(1), work)?
        .ok_or(FunctionBindingError::NoMatchingOverload)?;
    let Some(FunctionArgument::Value { value_type, .. }) = request.arguments.first() else {
        return Err(FunctionBindingError::NoMatchingOverload);
    };
    let DataType::List(item) = value_type.data_type() else {
        return Err(FunctionBindingError::NoMatchingOverload);
    };
    let DataType::Struct(fields) = item.data_type() else {
        return Err(FunctionBindingError::NoMatchingOverload);
    };
    super::struct_field_resolution::resolve_struct_field_ordinal_observed(fields, name, || {
        work.step().map_err(FunctionBindingError::Control)
    })?
    .ok_or_else(|| {
        FunctionBindingError::InvalidBinding(format!("struct field '{name}' does not exist").into())
    })
}

fn list_item_type(data_type: &DataType) -> Option<DataType> {
    match data_type {
        DataType::List(item) => Some(item.data_type().clone()),
        _ => None,
    }
}

fn map_key_value_types(data_type: &DataType) -> Option<(DataType, DataType)> {
    let DataType::Map(entries, _) = data_type else {
        return None;
    };
    let DataType::Struct(fields) = entries.data_type() else {
        return None;
    };
    (fields.len() == 2).then(|| (fields[0].data_type().clone(), fields[1].data_type().clone()))
}

fn widen_dynamic_carriers<E>(
    types: impl Iterator<Item = DataType>,
    creation: &mut super::scalar_construction::ScalarConstruction<'_, E>,
) -> Result<DataType, super::scalar_construction::Failure<E>> {
    let mut types = types;
    let Some(mut result) = types.next() else {
        return Ok(DataType::Null);
    };
    for value in types {
        result = creation.wider(&result, &value)?;
    }
    Ok(result)
}
fn list_type_with_construction<E>(
    item: DataType,
    creation: &mut super::scalar_construction::ScalarConstruction<'_, E>,
) -> Result<DataType, super::scalar_construction::Failure<E>> {
    Ok(DataType::List(creation.field("item", item, true)?))
}
fn map_type_with_construction<E>(
    key: DataType,
    value: DataType,
    creation: &mut super::scalar_construction::ScalarConstruction<'_, E>,
) -> Result<DataType, super::scalar_construction::Failure<E>> {
    creation.array::<Arc<arrow_schema::Field>>(2)?;
    let fields = vec![
        creation.field("key", key, false)?,
        creation.field("value", value, true)?,
    ];
    creation.arc_slice::<Arc<arrow_schema::Field>>(fields.len())?;
    let entries = creation.field("entries", DataType::Struct(fields.into()), false)?;
    Ok(DataType::Map(entries, false))
}
/// Type-only projection of owner-bound dynamic scalar rules. This exists for
/// legacy explain/type inspection callers; executable SQL always resolves the
/// full literal-aware binding below.
pub fn dynamic_scalar_data_type(name: &str, argument_types: &[DataType]) -> Option<DataType> {
    dynamic_scalar_data_type_with_construction(
        name,
        argument_types,
        &mut super::scalar_construction::ScalarConstruction::<std::convert::Infallible>::new(
            novarocks_type_contract::ValueTypeStorageLifetime::pure(),
            None,
        ),
    )
    .expect("pure dynamic carrier author")
}
fn dynamic_scalar_data_type_with_construction<E>(
    name: &str,
    argument_types: &[DataType],
    creation: &mut super::scalar_construction::ScalarConstruction<'_, E>,
) -> Result<Option<DataType>, super::scalar_construction::Failure<E>> {
    Ok(Some(match name {
        "__array_struct_subfield" => DataType::Null,
        "__struct_subfield" => DataType::Null,
        "flatten" => match argument_types.first() {
            Some(DataType::List(outer)) => match outer.data_type() {
                DataType::List(inner) => {
                    list_type_with_construction(inner.data_type().clone(), creation)?
                }
                _ => argument_types[0].clone(),
            },
            _ => DataType::Null,
        },
        "array_intersect" => list_type_with_construction(
            widen_dynamic_carriers(argument_types.iter().filter_map(list_item_type), creation)?,
            creation,
        )?,
        "zip" => {
            creation.collected_vec::<Arc<arrow_schema::Field>>(argument_types.len())?;
            let fields = argument_types
                .iter()
                .enumerate()
                .map(|(index, data_type)| {
                    let name = creation.col_name(index)?;
                    creation.field_owned(
                        name,
                        list_item_type(data_type).unwrap_or(DataType::Null),
                        true,
                    )
                })
                .collect::<Result<Vec<_>, _>>()?;
            creation.arc_slice::<Arc<arrow_schema::Field>>(fields.len())?;
            let result = DataType::Struct(fields.into());
            list_type_with_construction(result, creation)?
        }
        "greatest" | "least" => widen_dynamic_carriers(argument_types.iter().cloned(), creation)?,
        "map_concat" => {
            let mut entries = argument_types.iter().filter_map(map_key_value_types);
            let Some((mut key, mut value)) = entries.next() else {
                return Ok(Some(DataType::Null));
            };
            for (next_key, next_value) in entries {
                key = creation.wider(&key, &next_key)?;
                value = creation.wider(&value, &next_value)?;
            }
            map_type_with_construction(key, value, creation)?
        }
        "map_entries" => match argument_types.first() {
            Some(DataType::Map(entries, _)) => {
                list_type_with_construction(entries.data_type().clone(), creation)?
            }
            _ => DataType::Null,
        },
        "named_struct" => {
            creation.collected_vec::<Arc<arrow_schema::Field>>(argument_types.len() / 2)?;
            let fields = argument_types
                .iter()
                .skip(1)
                .step_by(2)
                .enumerate()
                .map(|(index, data_type)| {
                    let name = creation.col_name(index)?;
                    creation.field_owned(name, data_type.clone(), true)
                })
                .collect::<Result<Vec<_>, _>>()?;
            creation.arc_slice::<Arc<arrow_schema::Field>>(fields.len())?;

            DataType::Struct(fields.into())
        }
        "row" => {
            creation.collected_vec::<Arc<arrow_schema::Field>>(argument_types.len())?;
            let fields = argument_types
                .iter()
                .enumerate()
                .map(|(index, data_type)| {
                    let name = creation.col_name(index)?;
                    creation.field_owned(name, data_type.clone(), true)
                })
                .collect::<Result<Vec<_>, _>>()?;
            creation.arc_slice::<Arc<arrow_schema::Field>>(fields.len())?;

            DataType::Struct(fields.into())
        }
        "try_variant_get" | "variant_get" => DataType::LargeBinary,
        _ => return Ok(None),
    }))
}

fn full_list_item_with_creation<H>(
    ty: &FunctionValueType,
    work: &mut CompileCheckpoints<'_>,
    creation: Option<&mut dyn novarocks_type_contract::ValueSchemaCreationScope<H>>,
) -> Result<FunctionValueType, FunctionBindingCreationFailure<H>> {
    if ty.logical_type() != ValueLogicalType::Physical {
        return Err(FunctionBindingError::NoMatchingOverload.into());
    }
    match ty.data_type() {
        DataType::List(_) => with_binding_creation(creation, work, |cx| cx.child(ty, 0))?
            .ok_or_else(|| FunctionBindingError::NoMatchingOverload.into()),
        DataType::Null => with_binding_creation(creation, work, |cx| {
            cx.value(DataType::Null, true, ValueLogicalType::Physical)
        }),
        _ => Err(FunctionBindingError::NoMatchingOverload.into()),
    }
}
fn full_map_items_with_creation<H>(
    ty: &FunctionValueType,
    work: &mut CompileCheckpoints<'_>,
    mut creation: Option<&mut dyn novarocks_type_contract::ValueSchemaCreationScope<H>>,
) -> Result<(FunctionValueType, FunctionValueType), FunctionBindingCreationFailure<H>> {
    if ty.logical_type() != ValueLogicalType::Physical {
        return Err(FunctionBindingError::NoMatchingOverload.into());
    }
    let DataType::Map(entries, _) = ty.data_type() else {
        return Err(FunctionBindingError::NoMatchingOverload.into());
    };
    let DataType::Struct(fields) = entries.data_type() else {
        return Err(FunctionBindingError::NoMatchingOverload.into());
    };
    if fields.len() != 2 {
        return Err(FunctionBindingError::NoMatchingOverload.into());
    }
    let key = with_binding_creation(borrow_creator(&mut creation), work, |cx| cx.child(ty, 0))?
        .ok_or(FunctionBindingError::NoMatchingOverload)?;
    let value = with_binding_creation(borrow_creator(&mut creation), work, |cx| cx.child(ty, 1))?
        .ok_or(FunctionBindingError::NoMatchingOverload)?;
    Ok((key, value))
}

fn dynamic_value<H>(
    ty: DataType,
    nullable: bool,
    domain: ValueLogicalType,
    work: &mut CompileCheckpoints<'_>,
    creation: Option<&mut dyn novarocks_type_contract::ValueSchemaCreationScope<H>>,
) -> Result<FunctionValueType, FunctionBindingCreationFailure<H>> {
    with_binding_creation(creation, work, |cx| cx.value(ty, nullable, domain))
}
fn dynamic_nullable<H>(
    ty: &FunctionValueType,
    nullable: bool,
    work: &mut CompileCheckpoints<'_>,
    creation: Option<&mut dyn novarocks_type_contract::ValueSchemaCreationScope<H>>,
) -> Result<FunctionValueType, FunctionBindingCreationFailure<H>> {
    with_binding_creation(creation, work, |cx| cx.nullable(ty, nullable))
}
fn dynamic_list<H>(
    item: &FunctionValueType,
    nullable: bool,
    work: &mut CompileCheckpoints<'_>,
    creation: Option<&mut dyn novarocks_type_contract::ValueSchemaCreationScope<H>>,
) -> Result<FunctionValueType, FunctionBindingCreationFailure<H>> {
    with_binding_creation(creation, work, |cx| {
        super::signature::declared_list_with_construction(item, nullable, cx)
    })
}
fn dynamic_map<H>(
    key: &FunctionValueType,
    value: &FunctionValueType,
    nullable: bool,
    work: &mut CompileCheckpoints<'_>,
    creation: Option<&mut dyn novarocks_type_contract::ValueSchemaCreationScope<H>>,
) -> Result<FunctionValueType, FunctionBindingCreationFailure<H>> {
    with_binding_creation(creation, work, |cx| {
        super::signature::declared_map_with_construction(key, value, nullable, cx)
    })
}
fn dynamic_struct<H>(
    fields: Vec<(String, FunctionValueType)>,
    nullable: bool,
    work: &mut CompileCheckpoints<'_>,
    creation: Option<&mut dyn novarocks_type_contract::ValueSchemaCreationScope<H>>,
) -> Result<FunctionValueType, FunctionBindingCreationFailure<H>> {
    with_binding_creation(creation, work, |cx| {
        super::signature::declared_struct_with_construction(fields, nullable, cx)
    })
}
pub(super) fn row_field_ordinal(
    request: FunctionBindingRequest<'_>,
    work: &mut CompileCheckpoints<'_>,
) -> Result<usize, FunctionBindingError> {
    let [
        FunctionArgument::Value {
            value_type: row, ..
        },
        FunctionArgument::Value {
            value_type: index, ..
        },
    ] = request.arguments
    else {
        return Err(FunctionBindingError::NoMatchingOverload);
    };
    let DataType::Struct(fields) = row.data_type() else {
        return Err(FunctionBindingError::NoMatchingOverload);
    };
    if index.data_type() != &DataType::Int32
        || index.nullable()
        || index.logical_type() != ValueLogicalType::Physical
    {
        return Err(FunctionBindingError::NoMatchingOverload);
    }
    let index = constant_source(request.arguments.get(1), work)?
        .ok_or(FunctionBindingError::NoMatchingOverload)?;
    work.flush()?;
    index
        .signed_integer_observed(
            novarocks_type_contract::CompilePhase::FunctionSpecialization,
            work.control(),
        )?
        .and_then(|index| usize::try_from(index).ok())
        .filter(|&index| index < fields.len())
        .ok_or_else(|| {
            FunctionBindingError::InvalidBinding("invalid frozen ROW field ordinal".into())
        })
}

fn bind_dynamic_scalar_result_with_creation<H>(
    function_id: &FunctionId,
    overload: &FunctionOverloadId,
    name: &str,
    request: FunctionBindingRequest<'_>,
    work: &mut CompileCheckpoints<'_>,
    mut creation: Option<&mut dyn novarocks_type_contract::ValueSchemaCreationScope<H>>,
) -> Result<FunctionValueType, FunctionBindingCreationFailure<H>> {
    if name == "row" {
        let result = request.expected_result_type.ok_or_else(|| {
            FunctionBindingError::InvalidBinding(
                "ROW constructor requires its declared result".into(),
            )
        })?;
        let DataType::Struct(fields) = result.data_type() else {
            return Err(FunctionBindingError::NoMatchingOverload.into());
        };
        if result.nullable() || request.arguments.len() != fields.len() {
            return Err(FunctionBindingError::NoMatchingOverload.into());
        }
        binding_control::value_type(result, work)?;
        for (ordinal, argument) in request.arguments.iter().enumerate() {
            work.step()?;
            let FunctionArgument::Value { value_type, .. } = argument else {
                return Err(FunctionBindingError::NoMatchingOverload.into());
            };
            let field = with_binding_creation(borrow_creator(&mut creation), work, |cx| {
                cx.child(result, ordinal)
            })?
            .ok_or(FunctionBindingError::NoMatchingOverload)?;
            if !binding_control::exact_type(&field, value_type, work)? {
                return Err(FunctionBindingError::InvalidBinding(
                    "ROW field declaration differs from its value input".into(),
                )
                .into());
            }
        }
        return Ok(result.clone());
    }
    if name == "__row_field" {
        let ordinal = row_field_ordinal(request, work)?;
        let FunctionArgument::Value {
            value_type: row, ..
        } = &request.arguments[0]
        else {
            unreachable!("ROW argument checked with its ordinal")
        };
        let field = with_binding_creation(borrow_creator(&mut creation), work, |cx| {
            cx.child(row, ordinal)
        })?
        .ok_or(FunctionBindingError::NoMatchingOverload)?;
        return dynamic_nullable(
            &field,
            row.nullable() || field.nullable(),
            work,
            borrow_creator(&mut creation),
        );
    }
    if name == "map" {
        let [keys, values] = match request.arguments {
            [] => {
                return with_binding_creation(borrow_creator(&mut creation), work, |cx| {
                    let unknown = cx.value(DataType::Null, true, ValueLogicalType::Physical)?;
                    super::signature::declared_map_with_construction(&unknown, &unknown, false, cx)
                });
            }
            [
                FunctionArgument::Value {
                    value_type: keys, ..
                },
                FunctionArgument::Value {
                    value_type: values, ..
                },
            ] => [keys, values],
            _ => return Err(FunctionBindingError::NoMatchingOverload.into()),
        };
        let key = if keys.data_type() == &DataType::Null {
            keys.clone()
        } else {
            full_list_item_with_creation(keys, work, borrow_creator(&mut creation))?
        };
        let value = if values.data_type() == &DataType::Null {
            values.clone()
        } else {
            full_list_item_with_creation(values, work, borrow_creator(&mut creation))?
        };
        if matches!(
            key.logical_type(),
            ValueLogicalType::Json | ValueLogicalType::Variant
        ) {
            return Err(FunctionBindingError::NoMatchingOverload.into());
        }
        if novarocks_type_contract::KeyRelation::Identical
            .validate_type_observed(key.value_type(), |_| work.step())?
            .is_err()
        {
            return Err(FunctionBindingError::UnavailableImplementation(overload.clone()).into());
        }
        return dynamic_map(
            &key,
            &value,
            keys.nullable() || values.nullable(),
            work,
            borrow_creator(&mut creation),
        );
    }
    if function_id.as_str() == "builtin.scalar/__array_literal/v1" {
        let arguments = dynamic_values_with_creation(request, work, borrow_creator(&mut creation))?;
        return with_binding_creation(borrow_creator(&mut creation), work, |cx| {
            novarocks_type_contract::array_constructor_result_with_construction(
                &arguments,
                cx.storage(),
                cx.observer(),
            )
            .map_err(|error| match error {
                novarocks_type_contract::ArrayCommonTypeFailure::Construction(source) => source,
                novarocks_type_contract::ArrayCommonTypeFailure::Rule(reason) => {
                    use novarocks_type_contract::ArrayCommonRuleFailure as Rule;
                    let error = match reason {
                        Rule::IncompatibleDomains | Rule::IncompatibleScalarTypes => {
                            FunctionBindingError::NoMatchingOverload
                        }
                        Rule::UnreviewedHeterogeneousFamily
                        | Rule::UnreviewedLayoutReconciliation => {
                            FunctionBindingError::UnavailableImplementation(overload.clone())
                        }
                        Rule::NonnullableUnknown | Rule::MissingListChild => {
                            FunctionBindingError::InvalidBinding(
                                "ARRAY common source has contradictory type facts".into(),
                            )
                        }
                    };
                    novarocks_type_contract::ValueConstructionFailure::Observer(error.into())
                }
            })
        });
    }
    if name == "array_intersect" {
        let [
            FunctionArgument::Value {
                value_type: left, ..
            },
            FunctionArgument::Value {
                value_type: right, ..
            },
        ] = request.arguments
        else {
            return Err(FunctionBindingError::NoMatchingOverload.into());
        };
        let left = full_list_item_with_creation(left, work, borrow_creator(&mut creation))?;
        let right = full_list_item_with_creation(right, work, borrow_creator(&mut creation))?;
        let item = with_binding_creation(borrow_creator(&mut creation), work, |cx| {
            cx.trino_common(&left, &right)
        })?
        .ok_or(FunctionBindingError::NoMatchingOverload)?;
        let nullable = scalar_result_nullable(name, request, work)?;
        return dynamic_list(&item, nullable, work, creation);
    }
    let argument_types =
        dynamic_argument_data_types_with_creation(request, work, borrow_creator(&mut creation))?;
    validate_builtin_selected_domain(name, ScalarCarriers::from_data_types(&argument_types), work)?;
    let mut result = match name {
        "__struct_subfield" => {
            let Some(field_name) = utf8_constant(request.arguments.get(1), work)? else {
                return Err(FunctionBindingError::NoMatchingOverload.into());
            };
            struct_field_type(
                argument_types.first().unwrap_or(&DataType::Null),
                field_name,
                work,
            )?
            .ok_or(FunctionBindingError::NoMatchingOverload)?
        }
        "__array_struct_subfield" => {
            let Some(field_name) = utf8_constant(request.arguments.get(1), work)? else {
                return Err(FunctionBindingError::NoMatchingOverload.into());
            };
            let Some(DataType::List(item)) = argument_types.first() else {
                return Err(FunctionBindingError::NoMatchingOverload.into());
            };
            let field_type = struct_field_type(item.data_type(), field_name, work)?
                .ok_or(FunctionBindingError::NoMatchingOverload)?;
            with_binding_creation(borrow_creator(&mut creation), work, |cx| {
                list_type_with_construction(field_type, cx)
            })?
        }
        "named_struct" => {
            if request.arguments.is_empty() || !request.arguments.len().is_multiple_of(2) {
                return Err(FunctionBindingError::NoMatchingOverload.into());
            }
            with_binding_creation(borrow_creator(&mut creation), work, |cx| {
                cx.array::<Arc<arrow_schema::Field>>(request.arguments.len() / 2)
            })?;
            let mut fields = Vec::with_capacity(request.arguments.len() / 2);
            for pair in request.arguments.as_chunks::<2>().0 {
                work.step()?;
                let Some(field_name) = utf8_constant(pair.first(), work)? else {
                    return Err(FunctionBindingError::NoMatchingOverload.into());
                };
                let FunctionArgument::Value { value_type, .. } = &pair[1] else {
                    return Err(FunctionBindingError::NoMatchingOverload.into());
                };
                fields.push(with_binding_creation(
                    borrow_creator(&mut creation),
                    work,
                    |cx| cx.field(field_name, value_type.data_type().clone(), true),
                )?);
            }
            with_binding_creation(borrow_creator(&mut creation), work, |cx| {
                cx.arc_slice::<Arc<arrow_schema::Field>>(fields.len())
            })?;
            DataType::Struct(fields.into())
        }
        "transform_keys" | "transform_values" => {
            let [
                FunctionArgument::Lambda { result_type, .. },
                FunctionArgument::Value { value_type, .. },
            ] = request.arguments
            else {
                return Err(FunctionBindingError::NoMatchingOverload.into());
            };
            if !matches!(value_type.data_type(), DataType::Map(_, _))
                || !matches!(result_type.data_type(), DataType::Map(_, _))
            {
                return Err(FunctionBindingError::NoMatchingOverload.into());
            }
            result_type.data_type().clone()
        }
        other => {
            work.flush()?;
            let result = with_binding_creation(borrow_creator(&mut creation), work, |cx| {
                dynamic_scalar_data_type_with_construction(other, &argument_types, cx)
            })?;
            work.step()?;
            result.ok_or(FunctionBindingError::UnknownFunction)?
        }
    };
    if matches!(name, "variant_get" | "try_variant_get") {
        let count = request.arguments.len();
        if !(2..=3).contains(&count) {
            return Err(FunctionBindingError::InvalidArguments(
                format!("{name} expects 2 or 3 arguments, got {count}").into(),
            )
            .into());
        }
        if utf8_constant(request.arguments.get(1), work)?.is_none() {
            return Err(FunctionBindingError::InvalidArguments(
                format!("{name} path argument must be a string literal").into(),
            )
            .into());
        }
        if count == 3 {
            let Some(target) = utf8_constant(request.arguments.get(2), work)? else {
                return Err(FunctionBindingError::InvalidArguments(
                    format!("{name} type argument must be a string literal").into(),
                )
                .into());
            };
            with_binding_creation(borrow_creator(&mut creation), work, |cx| {
                cx.array::<u8>(target.trim().len())
            })?;
            result = novarocks_type_contract::variant_get_target_type(target)
                .map_err(FunctionBindingError::VariantTargetType)?;
        }
    }
    let nullable = match name {
        "named_struct" => false,
        "__struct_subfield" | "__array_struct_subfield" => true,
        _ => scalar_result_nullable(name, request, work)?,
    };
    let value = |index: usize| -> Result<&FunctionValueType, FunctionBindingError> {
        match request.arguments.get(index) {
            Some(FunctionArgument::Value { value_type, .. }) => Ok(value_type),
            _ => Err(FunctionBindingError::NoMatchingOverload),
        }
    };
    let mut full_result = dynamic_value(
        result,
        nullable,
        ValueLogicalType::Physical,
        work,
        borrow_creator(&mut creation),
    )?;
    match name {
        "flatten" => {
            let outer =
                full_list_item_with_creation(value(0)?, work, borrow_creator(&mut creation))?;
            let inner = full_list_item_with_creation(&outer, work, borrow_creator(&mut creation))?;
            full_result = with_binding_creation(borrow_creator(&mut creation), work, |cx| {
                super::signature::declared_list_exact_with_construction(&inner, nullable, cx)
            })?;
        }
        "zip" => {
            let arguments =
                dynamic_values_with_creation(request, work, borrow_creator(&mut creation))?;
            with_binding_creation(borrow_creator(&mut creation), work, |cx| {
                cx.collected_vec::<(String, FunctionValueType)>(arguments.len())
            })?;
            let fields = arguments
                .iter()
                .map(|value| {
                    work.step()?;
                    let item =
                        full_list_item_with_creation(value, work, borrow_creator(&mut creation))?;
                    let item = dynamic_nullable(&item, true, work, borrow_creator(&mut creation))?;
                    Ok((String::new(), item))
                })
                .collect::<Result<Vec<_>, FunctionBindingCreationFailure<H>>>()?;
            full_result = with_binding_creation(borrow_creator(&mut creation), work, |cx| {
                let row = super::signature::declared_struct_fields_with_construction(
                    fields, false, true, cx,
                )?;
                super::signature::declared_list_exact_with_construction(&row, nullable, cx)
            })?;
        }
        "map_entries" => {
            let (key, value) =
                full_map_items_with_creation(value(0)?, work, borrow_creator(&mut creation))?;
            full_result = with_binding_creation(borrow_creator(&mut creation), work, |cx| {
                cx.array::<(String, FunctionValueType)>(2)?;
                let entries = super::signature::declared_struct_fields_with_construction(
                    vec![(String::new(), key), (String::new(), value)],
                    false,
                    true,
                    cx,
                )?;
                super::signature::declared_list_exact_with_construction(
                    &entries,
                    full_result.nullable(),
                    cx,
                )
            })?;
        }
        "transform_keys" | "transform_values" => {
            let _ = full_map_items_with_creation(value(1)?, work, borrow_creator(&mut creation))?;
            let Some(FunctionArgument::Lambda { result_type, .. }) = request.arguments.first()
            else {
                return Err(FunctionBindingError::NoMatchingOverload.into());
            };
            let _ = full_map_items_with_creation(result_type, work, borrow_creator(&mut creation))?;
            full_result = result_type.clone();
        }
        "named_struct" => {
            let fields = {
                with_binding_creation(borrow_creator(&mut creation), work, |cx| {
                    cx.collected_vec::<(String, FunctionValueType)>(request.arguments.len() / 2)
                })?;
                request
                    .arguments
                    .as_chunks::<2>()
                    .0
                    .iter()
                    .map(|pair| {
                        work.step()?;
                        let name = utf8_constant(pair.first(), work)?
                            .ok_or(FunctionBindingError::NoMatchingOverload)?;
                        let FunctionArgument::Value { value_type, .. } = &pair[1] else {
                            return Err(FunctionBindingError::NoMatchingOverload.into());
                        };
                        with_binding_creation(borrow_creator(&mut creation), work, |cx| {
                            cx.array::<u8>(name.len())
                        })?;
                        Ok((name.to_string(), value_type.clone()))
                    })
                    .collect::<Result<Vec<_>, FunctionBindingCreationFailure<H>>>()?
            };
            full_result = dynamic_struct(
                fields,
                full_result.nullable(),
                work,
                borrow_creator(&mut creation),
            )?;
        }
        "__struct_subfield" | "__array_struct_subfield" => {
            let name = utf8_constant(request.arguments.get(1), work)?
                .ok_or(FunctionBindingError::NoMatchingOverload)?;
            if value(1)?.logical_type() != ValueLogicalType::Physical {
                return Err(FunctionBindingError::NoMatchingOverload.into());
            }
            let source = if name.is_empty() {
                return Err(FunctionBindingError::NoMatchingOverload.into());
            } else if self_array_subfield(function_id) {
                full_list_item_with_creation(value(0)?, work, borrow_creator(&mut creation))?
            } else {
                value(0)?.clone()
            };
            if source.logical_type() != ValueLogicalType::Physical {
                return Err(FunctionBindingError::NoMatchingOverload.into());
            }
            let DataType::Struct(fields) = source.data_type() else {
                return Err(FunctionBindingError::NoMatchingOverload.into());
            };
            let ordinal = super::struct_field_resolution::resolve_struct_field_ordinal_observed(
                fields,
                name,
                || work.step().map_err(FunctionBindingError::Control),
            )?
            .ok_or_else(|| {
                FunctionBindingError::InvalidBinding(
                    format!("struct field '{name}' does not exist").into(),
                )
            })?;
            let projected = with_binding_creation(borrow_creator(&mut creation), work, |cx| {
                cx.child(&source, ordinal)
            })?
            .ok_or(FunctionBindingError::NoMatchingOverload)?;
            if self_array_subfield(function_id) {
                full_result = dynamic_list(
                    &projected,
                    full_result.nullable(),
                    work,
                    borrow_creator(&mut creation),
                )?;
            } else {
                full_result = projected;
            }
        }
        "variant_get" | "try_variant_get" => {
            // The original runner has two input modes: nominal Variant bytes,
            // or JSON text parsed and validated by json_to_variant. Text
            // keeps its actual Physical/Json domain; it never signs Variant.
            let document = value(0)?;
            let admitted = match document.logical_type() {
                ValueLogicalType::Variant => document.data_type() == &DataType::LargeBinary,
                ValueLogicalType::Json => document.data_type() == &DataType::LargeBinary,
                ValueLogicalType::Physical => {
                    matches!(
                        document.data_type(),
                        DataType::Utf8 | DataType::Utf8View | DataType::Null
                    )
                }
                _ => false,
            };
            if !admitted {
                return Err(FunctionBindingError::NoMatchingOverload.into());
            }
            if value(1)?.logical_type() != ValueLogicalType::Physical
                || (request.arguments.len() == 3
                    && value(2)?.logical_type() != ValueLogicalType::Physical)
            {
                return Err(FunctionBindingError::NoMatchingOverload.into());
            }
            if request.arguments.len() == 2 {
                full_result = dynamic_value(
                    full_result.data_type().clone(),
                    full_result.nullable(),
                    ValueLogicalType::Variant,
                    work,
                    borrow_creator(&mut creation),
                )?;
            }
        }
        _ => {}
    }
    full_result = dynamic_nullable(&full_result, nullable, work, borrow_creator(&mut creation))?;
    binding_control::value_type(&full_result, work)?;
    Ok(full_result)
}

fn self_array_subfield(function_id: &FunctionId) -> bool {
    function_id.as_str() == "builtin.scalar/__array_struct_subfield/v1"
}

impl BuiltinDynamicScalarResolver {
    fn overload_for_request(&self, request: FunctionBindingRequest<'_>) -> &FunctionOverloadId {
        if request.arguments.is_empty()
            && let Some(empty) = &self.empty_map_overload
        {
            empty
        } else {
            &self.overload
        }
    }

    fn bind_selection_with_creation<H>(
        &self,
        request: FunctionBindingRequest<'_>,
        work: &mut CompileCheckpoints<'_>,
        mut creation: Option<&mut dyn novarocks_type_contract::ValueSchemaCreationScope<H>>,
    ) -> Result<FunctionBindingSelection, FunctionBindingCreationFailure<H>> {
        request_types_with_constants(request, work)?;
        if request.logical_argument_count != request.arguments.len() {
            return Err(FunctionBindingError::NoMatchingOverload.into());
        }
        let overload = self.overload_for_request(request);
        if matches!(self.canonical_name.as_ref(), "round" | "truncate") {
            let (arguments, result) = super::rounding_binding::bind(
                self.canonical_name.as_ref() == "round",
                request,
                work,
                borrow_creator(&mut creation),
            )?;
            let argument_types =
                with_binding_creation(creation, work, |cx| cx.publish_arguments(arguments))?;
            return Ok(FunctionBindingSelection {
                overload: overload.clone(),
                argument_types,
                result_type: FunctionResultType::Scalar(result),
                aggregate: None,
            });
        }
        if self.canonical_name.as_ref() == "map_concat" {
            let sources =
                dynamic_values_with_creation(request, work, borrow_creator(&mut creation))?;
            if sources.len() < 2
                || sources.iter().any(|source| {
                    !matches!(source.data_type(), DataType::Map(_, _) | DataType::Null)
                })
            {
                return Err(FunctionBindingError::NoMatchingOverload.into());
            }
            let mut result = sources[0].clone();
            for source in &sources[1..] {
                work.step()?;
                result = with_binding_creation(borrow_creator(&mut creation), work, |cx| {
                    cx.trino_common(&result, source)
                })?
                .ok_or(FunctionBindingError::NoMatchingOverload)?;
            }
            if result.data_type() == &DataType::Null {
                result = dynamic_map(&result, &result, true, work, borrow_creator(&mut creation))?;
            }
            let (key, value) =
                full_map_items_with_creation(&result, work, borrow_creator(&mut creation))?;
            // The output merge does not retain any input's physical sorted
            // flag or field labels. Its member declarations are the common K/V.
            result = with_binding_creation(borrow_creator(&mut creation), work, |cx| {
                super::signature::declared_map_exact_values_with_construction(
                    &key,
                    &value,
                    result.nullable(),
                    cx,
                )
            })?;
            let admitted = novarocks_type_contract::KeyRelation::Identical
                .validate_type_observed(key.value_type(), |_| work.step())?;
            if admitted.is_err() {
                return Err(
                    FunctionBindingError::UnavailableImplementation(overload.clone()).into(),
                );
            }
            with_binding_creation(borrow_creator(&mut creation), work, |cx| {
                cx.array::<FunctionArgumentType>(sources.len())
            })?;
            let targets = sources
                .iter()
                .map(|source| {
                    let target = dynamic_nullable(
                        &result,
                        source.nullable(),
                        work,
                        borrow_creator(&mut creation),
                    )?;
                    Ok(FunctionArgumentType::Value(target))
                })
                .collect::<Result<Vec<_>, FunctionBindingCreationFailure<H>>>()?;
            let argument_types =
                with_binding_creation(creation, work, |cx| cx.publish_arguments(targets))?;
            return Ok(FunctionBindingSelection {
                overload: overload.clone(),
                argument_types,
                result_type: FunctionResultType::Scalar(result),
                aggregate: None,
            });
        }
        if super::scalar_extrema_owner::operation(&self.canonical_name) {
            let sources =
                dynamic_values_with_creation(request, work, borrow_creator(&mut creation))?;
            let Some((first, rest)) = sources.split_first() else {
                return Err(FunctionBindingError::NoMatchingOverload.into());
            };
            let mut result = (*first).clone();
            for source in rest {
                work.step()?;
                result = with_binding_creation(borrow_creator(&mut creation), work, |cx| {
                    cx.trino_common(&result, source)
                })?
                .ok_or(FunctionBindingError::NoMatchingOverload)?;
            }
            if !crate::comparison::ExtremaOrder::supports(
                result.value_type(),
                result.data_type(),
                || work.step(),
            )? {
                return Err(FunctionBindingError::NoMatchingOverload.into());
            }
            with_binding_creation(borrow_creator(&mut creation), work, |cx| {
                cx.collected_vec::<FunctionArgumentType>(sources.len())
            })?;
            let mut targets = Vec::with_capacity(sources.len());
            for source in sources {
                work.step()?;
                let ty = dynamic_nullable(
                    &result,
                    source.nullable() || source.data_type() == &DataType::Null,
                    work,
                    borrow_creator(&mut creation),
                )?;
                targets.push(FunctionArgumentType::Value(ty));
            }
            let argument_types =
                with_binding_creation(creation, work, |cx| cx.publish_arguments(targets))?;
            return Ok(FunctionBindingSelection {
                overload: overload.clone(),
                argument_types,
                result_type: FunctionResultType::Scalar(result),
                aggregate: None,
            });
        }
        if self.canonical_name.as_ref() == "nullif" {
            let [
                FunctionArgument::Value {
                    value_type: left, ..
                },
                FunctionArgument::Value {
                    value_type: right, ..
                },
            ] = request.arguments
            else {
                return Err(FunctionBindingError::NoMatchingOverload.into());
            };
            let common = with_binding_creation(borrow_creator(&mut creation), work, |cx| {
                cx.trino_common(left, right)
            })?
            .ok_or(FunctionBindingError::NoMatchingOverload)?;
            let left_comparison = dynamic_nullable(
                &common,
                left.nullable(),
                work,
                borrow_creator(&mut creation),
            )?;
            let right = dynamic_nullable(
                &common,
                right.nullable(),
                work,
                borrow_creator(&mut creation),
            )?;
            work.flush()?;
            super::nullif::prepare_equality(&left_comparison, &right, work.control())?;
            let result = dynamic_nullable(left, true, work, borrow_creator(&mut creation))?;
            with_binding_creation(borrow_creator(&mut creation), work, |cx| {
                cx.array::<FunctionArgumentType>(2)
            })?;
            let argument_types = with_binding_creation(creation, work, |cx| {
                cx.publish_arguments(vec![
                    FunctionArgumentType::Value(left.clone()),
                    FunctionArgumentType::Value(right),
                ])
            })?;
            return Ok(FunctionBindingSelection {
                overload: overload.clone(),
                argument_types,
                result_type: FunctionResultType::Scalar(result),
                aggregate: None,
            });
        }
        let result = bind_dynamic_scalar_result_with_creation(
            &self.function_id,
            overload,
            &self.canonical_name,
            request,
            work,
            borrow_creator(&mut creation),
        )?;
        let argument_types = if self.canonical_name.as_ref() == "array_intersect" {
            let item = result
                .value_type()
                .child_type_at(0)
                .ok_or(FunctionBindingError::NoMatchingOverload)?;
            if novarocks_type_contract::KeyRelation::Identical
                .validate_type_observed(item, |_| work.step())?
                .is_err()
            {
                return Err(
                    FunctionBindingError::UnavailableImplementation(overload.clone()).into(),
                );
            }
            with_binding_creation(borrow_creator(&mut creation), work, |cx| {
                cx.array::<FunctionArgumentType>(request.arguments.len())
            })?;
            request
                .arguments
                .iter()
                .map(|argument| {
                    work.step()?;
                    let FunctionArgument::Value {
                        value_type: source, ..
                    } = argument
                    else {
                        return Err(FunctionBindingError::NoMatchingOverload.into());
                    };
                    let target = dynamic_nullable(
                        &result,
                        source.nullable(),
                        work,
                        borrow_creator(&mut creation),
                    )?;
                    if !novarocks_type_contract::array_common_coercion_types_valid_observed(
                        source,
                        &target,
                        || work.step(),
                    )? {
                        return Err(FunctionBindingError::NoMatchingOverload.into());
                    }
                    Ok(FunctionArgumentType::Value(target))
                })
                .collect::<Result<Vec<_>, FunctionBindingCreationFailure<H>>>()?
        } else if matches!(self.canonical_name.as_ref(), "flatten" | "zip") {
            with_binding_creation(borrow_creator(&mut creation), work, |cx| {
                cx.collected_vec::<FunctionArgumentType>(request.arguments.len())
            })?;
            request
                .arguments
                .iter()
                .map(|argument| {
                    work.step()?;
                    let FunctionArgument::Value {
                        value_type: source, ..
                    } = argument
                    else {
                        return Err(FunctionBindingError::NoMatchingOverload.into());
                    };
                    let item = match self.canonical_name.as_ref() {
                        "flatten"
                            if !matches!(source.data_type(), DataType::List(field)
                            if matches!(field.data_type(), DataType::List(_))) =>
                        {
                            &result
                        }
                        "zip" if source.data_type() == &DataType::Null => source,
                        _ => return Ok(FunctionArgumentType::Value(source.clone())),
                    };
                    // SQL unknown can stand for a nullable List. Freeze the
                    // concrete nested shape before preparing the selected kernel.
                    let target =
                        dynamic_list(item, source.nullable(), work, borrow_creator(&mut creation))?;
                    if !novarocks_type_contract::array_common_coercion_types_valid_observed(
                        source,
                        &target,
                        || work.step(),
                    )? {
                        return Err(FunctionBindingError::NoMatchingOverload.into());
                    }
                    Ok(FunctionArgumentType::Value(target))
                })
                .collect::<Result<Vec<_>, FunctionBindingCreationFailure<H>>>()?
        } else if self.function_id.as_str() == "builtin.scalar/__array_literal/v1" {
            let item = full_list_item_with_creation(&result, work, borrow_creator(&mut creation))?;
            with_binding_creation(borrow_creator(&mut creation), work, |cx| {
                cx.collected_vec::<FunctionArgumentType>(request.arguments.len())
            })?;
            request
                .arguments
                .iter()
                .map(|argument| {
                    let FunctionArgument::Value {
                        value_type: source, ..
                    } = argument
                    else {
                        return Err(FunctionBindingError::NoMatchingOverload.into());
                    };
                    let target = dynamic_nullable(
                        &item.clone(),
                        source.nullable(),
                        work,
                        borrow_creator(&mut creation),
                    )?;
                    work.step()?;
                    with_binding_creation(borrow_creator(&mut creation), work, |cx| {
                        super::value_conversion::conversion_intermediate_type_with_construction(
                            source, &target, cx,
                        )
                        .map_err(super::scalar_construction::binding_owner_failure)
                    })?;
                    work.step()?;
                    Ok(FunctionArgumentType::Value(target))
                })
                .collect::<Result<Vec<_>, FunctionBindingCreationFailure<H>>>()?
        } else {
            let original = binding_control::argument_types_with_creation(
                request,
                work,
                borrow_creator(&mut creation),
            )?;
            // The original owning iterator cheaply clones each immutable type;
            // only its new Vec and subsequent actual guarded publisher are new.
            // TypedFactIntoIter is ExactSizeIterator, not TrustedLen. The
            // original default Vec collector also requests MIN_NON_ZERO_CAP
            // for small nonempty input. Reuse the sole bounded push upper.
            with_binding_creation(borrow_creator(&mut creation), work, |cx| {
                cx.collected_vec::<FunctionArgumentType>(original.len())
            })?;
            original.into_iter().collect::<Vec<_>>()
        };
        let argument_types = with_binding_creation(borrow_creator(&mut creation), work, |cx| {
            cx.publish_arguments(argument_types)
        })?;
        Ok(FunctionBindingSelection {
            overload: overload.clone(),
            argument_types,
            result_type: FunctionResultType::Scalar(result),
            aggregate: None,
        })
    }
    fn resolve_with_creation<H>(
        &self,
        request: FunctionBindingRequest<'_>,
        creation: Option<&mut dyn novarocks_type_contract::ValueSchemaCreationScope<H>>,
        control: &dyn PureCompileControl,
    ) -> Result<FunctionBindingSelection, FunctionBindingCreationFailure<H>> {
        binding_control::created_scope(control, |work| {
            self.bind_selection_with_creation(request, work, creation)
        })
    }
    pub(crate) fn validate_selected_with_creator_in<H>(
        &self,
        selected: &FunctionBindingSelection,
        request: FunctionBindingRequest<'_>,
        creation: &mut dyn novarocks_type_contract::ValueSchemaCreationScope<H>,
        control: &dyn PureCompileControl,
    ) -> Result<(), FunctionBindingCreationFailure<H>> {
        self.validate_selected_with_creation(selected, request, Some(creation), control)
    }
    fn validate_selected_with_creation<H>(
        &self,
        selected: &FunctionBindingSelection,
        request: FunctionBindingRequest<'_>,
        mut creation: Option<&mut dyn novarocks_type_contract::ValueSchemaCreationScope<H>>,
        control: &dyn PureCompileControl,
    ) -> Result<(), FunctionBindingCreationFailure<H>> {
        binding_control::created_scope(control, |work| {
            request_types_with_constants(request, work)?;
            if request.logical_argument_count != request.arguments.len() {
                return Err(FunctionBindingError::NoMatchingOverload.into());
            }
            if &selected.overload != self.overload_for_request(request) {
                return Err(
                    FunctionBindingError::UnknownOverload(selected.overload.clone()).into(),
                );
            }
            work.flush()?;
            let expected =
                self.resolve_with_creation(request, borrow_creator(&mut creation), work.control())?;
            if binding_control::same_selection(selected, &expected, work)? {
                Ok(())
            } else {
                Err(FunctionBindingError::InvalidBinding(
                    "selected dynamic scalar binding differs from its declared overload".into(),
                )
                .into())
            }
        })
    }
}
impl FunctionBindingResolver for BuiltinDynamicScalarResolver {
    fn resolve(
        &self,
        request: FunctionBindingRequest<'_>,
        control: &dyn PureCompileControl,
    ) -> Result<FunctionBindingSelection, FunctionBindingError> {
        self.resolve_with_creation::<std::convert::Infallible>(request, None, control)
            .map_err(FunctionBindingCreationFailure::into_pure)
    }
    fn select_at_overload_observed(
        &self,
        overload: &FunctionOverloadId,
        request: FunctionBindingRequest<'_>,
        control: &dyn PureCompileControl,
    ) -> Result<FunctionBindingSelection, FunctionBindingError> {
        binding_control::created_scope(control, |work| {
            if overload != self.overload_for_request(request) {
                return Err(FunctionBindingError::UnknownOverload(overload.clone()).into());
            }
            self.bind_selection_with_creation::<std::convert::Infallible>(request, work, None)
        })
        .map_err(FunctionBindingCreationFailure::into_pure)
    }
    fn validate_selected(
        &self,
        selected: &FunctionBindingSelection,
        request: FunctionBindingRequest<'_>,
        control: &dyn PureCompileControl,
    ) -> Result<(), FunctionBindingError> {
        self.validate_selected_with_creation::<std::convert::Infallible>(
            selected, request, None, control,
        )
        .map_err(FunctionBindingCreationFailure::into_pure)
    }
}

pub(super) fn returns_null_on_unknown(
    name: &str,
    signature: &str,
    actuals: ScalarTypes<'_>,
    work: &mut CompileCheckpoints<'_>,
) -> Result<bool, novarocks_type_contract::CompileControlError> {
    if matches!(
        builtin_disposition(name),
        Some(BuiltinDisposition::WindowBoundary)
    ) {
        return Ok(true);
    }
    let Some(effects) = scalar_overload_effects(name, signature) else {
        return Ok(false);
    };
    for (ordinal, actual) in actuals.iter().enumerate() {
        work.step()?;
        if actual.data_type() == &DataType::Null && effects.null_behavior.rejects_null_at(ordinal) {
            return Ok(true);
        }
    }
    Ok(false)
}

fn scalar_overload_effects(
    name: &str,
    signature: &str,
) -> Option<novarocks_type_contract::FunctionEffectDeclaration> {
    match name {
        name if super::window_ranking_owner::operation(name).is_some() => {
            Some(super::window_ranking_owner::effects())
        }
        name if super::window_value_owner::operation(name).is_some() => {
            Some(super::window_value_owner::effects())
        }
        name if super::window_ntile_owner::operation(name).is_some() => {
            Some(super::window_ntile_owner::effects())
        }
        name if super::window_offset_owner::operation(name).is_some() => {
            Some(super::window_offset_owner::effects())
        }
        "abs" => Some(super::abs_owner::effects(signature)),
        super::negation_owner::NAME => super::negation_owner::effects(signature),
        name if super::scalar_rows_owner::operation(name).is_some() => {
            super::scalar_rows_owner::operation(name).map(super::scalar_rows_owner::effects)
        }
        name if super::control_owner::operation(name).is_some() => {
            Some(super::control_owner::effects(
                super::control_owner::operation(name).expect("matched control operation"),
            ))
        }
        name if let Some(operation) = TrinoByteOp::from_name(name) => {
            Some(super::string_binary::trino_effects(operation, signature))
        }
        name if let Some(operation) = super::json_sql::JsonFunction::from_name(name) => {
            Some(super::parse_json_owner::effects(operation))
        }
        "__json_canonical_key" => Some(super::json_canonical_owner::effects()),
        super::like_escape_owner::BOOLEAN_NOT | super::like_escape_owner::LIKE => {
            Some(super::like_escape_owner::effects(name, signature))
        }
        "chr" | "codepoint" => Some(super::string_measure_owner::codepoint_effects()),
        name if super::string_measure_owner::operation(name).is_some() => {
            Some(super::string_measure_owner::effects())
        }
        "normalize" => Some(super::string_case_owner::normalize_effects()),
        name if super::string_case_owner::operation(name).is_some() => {
            Some(super::string_case_owner::effects())
        }
        name @ "concat" => super::string_concat_owner::overload_kind(name, signature)
            .map(super::string_concat_owner::effects),
        name if super::string_trim_owner::operation(name).is_some() => {
            Some(super::string_trim_owner::effects())
        }
        name if super::string_translate_owner::operation(name).is_some() => {
            Some(super::string_translate_owner::effects())
        }
        name if super::string_url_encode_owner::operation(name).is_some() => {
            Some(super::string_url_encode_owner::effects())
        }
        name if let Some(operation) = super::string_parse_url_owner::operation(name) => {
            Some(super::string_parse_url_owner::effects(operation))
        }
        name if super::string_substring_owner::operation(name).is_some() => {
            Some(super::string_substring_owner::effects())
        }
        "strpos" => Some(super::string_locate_owner::strpos_effects(
            if signature.contains(",i64)") { 3 } else { 2 },
        )),
        name if super::string_initcap_owner::operation(name).is_some() => {
            Some(super::string_initcap_owner::effects())
        }
        name if super::string_pad_owner::operation(name).is_some() => {
            Some(super::string_pad_owner::trino_effects())
        }
        name if super::string_replace_owner::operation(name).is_some() => {
            Some(super::string_replace_owner::effects())
        }
        name if super::string_split_part_owner::operation(name).is_some() => {
            Some(super::string_split_part_owner::trino_effects())
        }
        name if super::string_concat_ws_owner::operation(name).is_some() => {
            Some(super::string_concat_ws_owner::trino_effects(signature))
        }
        "split" => Some(super::string_split_owner::trino_effects()),
        "slice" => Some(super::array_slice_owner::effects()),
        "repeat" => Some(super::array_generation_owner::effects(name)),
        name if let Some(op) = super::array_relation_owner::operation(name) => {
            Some(super::array_relation_owner::effects(op))
        }
        name if super::array_order_owner::operation(name).is_some() => {
            Some(super::array_order_owner::effects())
        }
        "array_join" => Some(super::array_join_owner::effects()),
        "__map_element_at" | "__map_subscript" | "element_at" => {
            Some(super::map_element_at_owner::effects(name))
        }
        "__array_element_at" => Some(super::array_element_at_owner::effects()),
        super::array_element_at_owner::SUBSCRIPT_NAME => {
            Some(super::array_element_at_owner::subscript_effects())
        }
        name if super::map_projection_owner::operation(name).is_some() => {
            Some(super::map_projection_owner::effects())
        }
        name if super::collection_cardinality_owner::operation(name).is_some() => {
            Some(super::collection_cardinality_owner::effects())
        }
        "reverse" => Some(super::string_reverse_owner::effects()),
        name if super::bit_shift_owner::operation(name).is_some() => {
            Some(super::bit_shift_owner::effects())
        }
        name if super::bitwise_owner::operation(name).is_some() => {
            Some(super::bitwise_owner::effects())
        }
        "rand" | "random" => Some(super::rand_owner::effects(!signature.starts_with("()"))),
        "sleep" => Some(super::sleep_owner::effects()),
        name if super::numeric_elementary_owner::is_installed(name) => {
            Some(super::numeric_elementary_owner::effects())
        }
        name if super::numeric_binary_owner::operation(name).is_some() => {
            Some(super::numeric_binary_owner::effects())
        }
        name if super::numeric_unary_owner::operation(name).is_some()
            || matches!(name, "cosh" | "sinh" | "tanh") =>
        {
            Some(super::numeric_unary_owner::effects())
        }
        _ => None,
    }
}

pub(super) fn scalar_definition_parts(
    name: &str,
    signatures: &[String],
    kind: FunctionKind,
) -> Result<(FunctionBindingDeclaration, BuiltinScalarResolver), FunctionCatalogError> {
    let overloads = signatures
        .iter()
        .map(|signature| builtin_scalar_overload_id(name, signature, kind))
        .collect::<Result<Vec<_>, _>>()?;
    let function_id = builtin_scalar_function_id(name, kind)?;
    let resolver = BuiltinScalarResolver {
        function_id: function_id.clone(),
        canonical_name: name.into(),
        overloads: overloads.clone().into_boxed_slice(),
    };
    let result_domain = builtin_fixed_result_domain(&function_id);
    let declaration = FunctionBindingDeclaration::try_new(
        function_id,
        kind,
        overloads
            .into_iter()
            .zip(signatures)
            .map(|(identity, signature)| {
                let effects = scalar_overload_effects(name, signature);
                FunctionOverloadDeclaration {
                    semantics: effects
                        .as_ref()
                        .map(FunctionSemantics::from_effects)
                        .unwrap_or_else(|| builtin_scalar_semantics(name)),
                    effects,
                    identity,
                    argument_pattern: signature.clone().into_boxed_str(),
                    result_pattern: match result_domain {
                        Some(domain) => format!(
                            "{signature};root={}",
                            domain.metadata_value().expect("declared semantic root")
                        )
                        .into_boxed_str(),
                        None => signature.clone().into_boxed_str(),
                    },
                    aggregate: None,
                }
            })
            .chain((name == "array_sort").then(|| {
                super::collection_lambda::signature(name)
                    .expect("declared array_sort comparator")
                    .declaration()
            })),
    )
    .map_err(|error| FunctionCatalogError::InvalidStableIdentity {
        subject: "builtin scalar binding declaration",
        value: error.to_string().into(),
    })?;
    Ok((declaration, resolver))
}

pub(super) fn dynamic_definition_parts(
    name: &str,
) -> Result<(FunctionBindingDeclaration, BuiltinDynamicScalarResolver), FunctionCatalogError> {
    if !matches!(
        builtin_disposition(name),
        Some(BuiltinDisposition::InstalledScalar(_))
    ) {
        return Err(FunctionCatalogError::InvalidStableIdentity {
            subject: "unclassified dynamic scalar implementation",
            value: name.into(),
        });
    }
    let function_id =
        FunctionId::try_new(format!("builtin.scalar/{name}/v1")).map_err(|error| {
            FunctionCatalogError::InvalidStableIdentity {
                subject: "dynamic scalar function",
                value: error.to_string().into(),
            }
        })?;
    let overload_identity = if name == "map" {
        "builtin.scalar/map/array-keys-array-values-v1".to_string()
    } else if super::scalar_extrema_owner::operation(name) || name == "nullif" {
        format!("builtin.scalar/{name}/dynamic-v2")
    } else {
        format!("builtin.scalar/{name}/dynamic-v1")
    };
    let overload = FunctionOverloadId::try_new(overload_identity).map_err(|error| {
        FunctionCatalogError::InvalidStableIdentity {
            subject: "dynamic scalar overload",
            value: error.to_string().into(),
        }
    })?;
    let empty_map_overload = (name == "map")
        .then(|| FunctionOverloadId::try_new("builtin.scalar/map/empty-v1"))
        .transpose()
        .map_err(|error| FunctionCatalogError::InvalidStableIdentity {
            subject: "empty map scalar overload",
            value: error.to_string().into(),
        })?;
    let pure_effects = match name {
        "map" => Some(super::array_literal_owner::map_effects()),
        "row" | "__row_field" => Some(super::row_owner::effects()),
        "__array_struct_subfield" => Some(super::array_struct_subfield_owner::effects()),
        "map_entries" => Some(super::map_entries_owner::effects()),
        name if super::array_structure_owner::operation(name).is_some() => {
            Some(super::array_structure_owner::effects())
        }
        "array_intersect" => Some(super::array_relation_owner::effects(
            super::array_relation::Operation::Intersect,
        )),
        "map_concat" => Some(super::map_concat_owner::effects()),
        "__array_literal" => Some(super::array_literal_owner::effects()),
        "truncate" => Some(super::truncate_owner::effects()),
        "round" => Some(super::round_owner::effects()),
        "nullif" => Some(super::nullif_owner::effects()),
        name if super::scalar_extrema_owner::operation(name) => {
            Some(super::scalar_extrema_owner::effects())
        }
        _ => None,
    };
    let public_signatures: &[(&str, &str)] = match name {
        "__array_literal" => &[("T...", "array(T)")],
        // T is the selected field of the input row, named by the constant VARCHAR.
        "__array_struct_subfield" => &[("array(row(...)), varchar", "array(T)")],
        "map_entries" => &[("map(K,V)", "array(row(K,V))")],
        "array_intersect" => &[("array(T), array(T)", "array(T)")],
        "flatten" => &[("array(array(T))", "array(T)")],
        "zip" => &[
            ("array(T1), array(T2)", "array(row(T1,T2))"),
            ("array(T1), array(T2), array(T3)", "array(row(T1,T2,T3))"),
            (
                "array(T1), array(T2), array(T3), array(T4)",
                "array(row(T1,T2,T3,T4))",
            ),
            (
                "array(T1), array(T2), array(T3), array(T4), array(T5)",
                "array(row(T1,T2,T3,T4,T5))",
            ),
        ],
        "map_concat" => &[("map(K,V), map(K,V), map(K,V)...", "map(K,V)")],
        "greatest" | "least" => &[("T...", "T")],
        "round" | "truncate" => super::rounding_binding::public_signatures(name),
        "nullif" => &[("T, T", "T")],
        _ => &[],
    };
    let overload_declaration = if let Some(effects) = pure_effects {
        FunctionOverloadDeclaration::from_effects(
            overload.clone(),
            if name == "map" {
                "(array(K),array(V)), comparable K"
            } else {
                "owner-derived"
            },
            if name == "map" {
                "map(K,V)"
            } else {
                "owner-derived"
            },
            None,
            effects,
        )
    } else {
        FunctionOverloadDeclaration {
            effects: None,
            semantics: builtin_scalar_semantics(name),
            identity: overload.clone(),
            argument_pattern: "owner-derived".into(),
            result_pattern: "owner-derived".into(),
            aggregate: None,
        }
    };
    let empty = empty_map_overload.iter().map(|empty| {
        FunctionOverloadDeclaration::from_effects(
            empty.clone(),
            "()",
            "map(unknown,unknown)",
            None,
            super::array_literal_owner::map_effects(),
        )
    });
    let declaration = FunctionBindingDeclaration::try_new(
        function_id.clone(),
        FunctionKind::Scalar,
        std::iter::once(overload_declaration).chain(empty),
    )
    .map_err(|error| FunctionCatalogError::InvalidStableIdentity {
        subject: "dynamic scalar binding declaration",
        value: error.to_string().into(),
    })?;
    let declaration = if let Some(empty) = &empty_map_overload {
        declaration
            .with_public_signatures([
                (
                    overload.clone(),
                    vec![FunctionPublicSignature::new(
                        "array(K), array(V)",
                        "map(K,V)",
                        "",
                    )],
                ),
                (
                    empty.clone(),
                    vec![FunctionPublicSignature::new("", "map(unknown,unknown)", "")],
                ),
            ])
            .map_err(public_signature_error)?
    } else {
        attach_public_signatures(declaration, public_signatures)?
    };
    let resolver = BuiltinDynamicScalarResolver {
        function_id,
        canonical_name: name.into(),
        overload,
        empty_map_overload,
    };
    Ok((declaration, resolver))
}

// A single native binding family can supply several SQL call shapes, like
// COUNT's zero-argument and one-argument forms. Freeze the display strings
// under that family's original stable identity.
fn attach_public_signatures(
    declaration: FunctionBindingDeclaration,
    forms: &[(&str, &str)],
) -> Result<FunctionBindingDeclaration, FunctionCatalogError> {
    if forms.is_empty() {
        return Ok(declaration);
    }
    let [overload] = declaration.overloads() else {
        return Err(FunctionCatalogError::InvalidStableIdentity {
            subject: "builtin family public signatures",
            value: declaration.function_id().as_str().into(),
        });
    };
    let id = overload.identity.clone();
    declaration
        .with_public_signatures([(id, owned_public_signatures(forms))])
        .map_err(public_signature_error)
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

pub fn contribute_builtin_functions(
    builder: &mut EngineFunctionCatalogBuilder,
) -> Result<(), FunctionCatalogError> {
    builder.register(super::value_conversion::value_conversion_definition()?)?;
    super::temporal_context::register(builder)?;
    for &operation in super::date_shift_owner::FUNCTIONS {
        builder.register(super::date_shift_owner::definition(operation)?)?;
    }
    for operator in super::temporal_arithmetic_owner::OPERATORS {
        builder.register(super::temporal_arithmetic_owner::definition(operator)?)?;
    }
    for operator in novarocks_type_contract::OperatorFunction::ALL {
        if operator.arithmetic().is_some() || operator.comparison_overload_text().is_some() {
            builder.register(super::binary_operator_owner::definition(operator)?)?;
        }
    }
    builder.register(super::binary_operator_owner::modulus_definition()?)?;
    builder.register(super::in_list_owner::definition()?)?;
    super::collection_lambda::register(builder, Some(super::collection_lambda::prepare_kernel))?;
    builder.register(super::array_generation_owner::sequence_definition()?)?;
    for name in DYNAMIC_SCALAR_FUNCTIONS {
        let (declaration, resolver) = dynamic_definition_parts(name)?;
        let definition = match *name {
            "__array_struct_subfield" => {
                super::array_struct_subfield_owner::definition(name, declaration, resolver)?
            }
            "map_entries" => super::map_entries_owner::definition(name, declaration, resolver)?,
            name if super::array_structure_owner::operation(name).is_some() => {
                super::array_structure_owner::dynamic_definition(name, declaration, resolver)?
            }
            "array_intersect" => {
                super::array_relation_owner::dynamic_definition(name, declaration, resolver)?
            }
            "map_concat" => super::map_concat_owner::definition(name, declaration, resolver)?,
            "row" | "__row_field" => super::row_owner::definition(name, declaration, resolver)?,
            "__array_literal" | "map" => {
                super::array_literal_owner::definition(name, declaration, resolver)?
            }
            "truncate" => super::truncate_owner::definition(declaration, resolver)?,
            "round" => super::round_owner::definition(declaration, resolver)?,
            "nullif" => super::nullif_owner::definition(declaration, resolver)?,
            name if super::scalar_extrema_owner::operation(name) => {
                super::scalar_extrema_owner::definition(name, declaration, resolver)?
            }
            _ => FunctionDefinition::bound_with_owner(
                name,
                if *name == "named_struct" {
                    FunctionVisibility::Hidden
                } else {
                    FunctionVisibility::Public
                },
                declaration,
                crate::FunctionBindingResolverOwner::dynamic_scalar(Arc::new(resolver)),
                None,
            )?,
        };
        builder.register(definition)?;
    }
    for (name, signatures) in registry::builtin_scalar_declarations() {
        if name == "sequence" {
            continue;
        }
        let kind = match builtin_disposition(&name) {
            Some(BuiltinDisposition::InstalledScalar(_)) => FunctionKind::Scalar,
            Some(BuiltinDisposition::WindowBoundary) => FunctionKind::Window,
            Some(BuiltinDisposition::Unavailable)
                if matches!(name.as_str(), "cosh" | "sinh" | "tanh") =>
            {
                FunctionKind::Scalar
            }
            Some(
                BuiltinDisposition::AggregateBoundary
                | BuiltinDisposition::InstalledHigherOrder
                | BuiltinDisposition::LoweredOnly
                | BuiltinDisposition::Unavailable,
            ) => continue,
            None => {
                return Err(FunctionCatalogError::InvalidStableIdentity {
                    subject: "unclassified builtin implementation",
                    value: name.into(),
                });
            }
        };
        let (declaration, resolver) = scalar_definition_parts(&name, &signatures, kind)?;
        let typed_signatures = registry::scalar_signatures(&name).ok_or_else(|| {
            FunctionCatalogError::InvalidStableIdentity {
                subject: "builtin scalar registry signature presentation",
                value: name.clone().into_boxed_str(),
            }
        })?;
        let mut public_signatures = Vec::new();
        for (canonical, typed) in signatures.iter().zip(typed_signatures) {
            let id = builtin_scalar_overload_id(&name, canonical, kind)?;
            if declaration
                .overloads()
                .iter()
                .any(|overload| overload.identity == id)
            {
                let shapes =
                    match name.as_str() {
                        "json_parse" => owned_public_signatures(&[("varchar(x)", "json")]),
                        "json_scalar" => owned_public_signatures(&[
                            ("unknown", "json"),
                            ("boolean", "json"),
                            ("tinyint", "json"),
                            ("smallint", "json"),
                            ("integer", "json"),
                            ("bigint", "json"),
                            ("real", "json"),
                            ("double", "json"),
                            ("decimal(p,s)", "json"),
                            ("varchar(x)", "json"),
                            ("char(x)", "json"),
                            ("date", "json"),
                            ("time(p)", "json"),
                            ("time(p) with time zone", "json"),
                            ("timestamp(p)", "json"),
                            ("timestamp(p) with time zone", "json"),
                        ]),
                        _ => vec![typed.public_signature(builtin_fixed_result_domain(
                            declaration.function_id(),
                        ))],
                    };
                public_signatures.push((id, shapes));
            }
        }
        if name == "array_sort" {
            let comparator =
                super::collection_lambda::signature(&name).expect("declared array_sort comparator");
            public_signatures.push((comparator.overload(), vec![comparator.public_signature()]));
        }
        let declaration = declaration
            .with_public_signatures(public_signatures)
            .map_err(public_signature_error)?;
        let definition = match name.as_str() {
            name if super::window_ranking_owner::operation(name).is_some() => {
                super::window_ranking_owner::definition(name, declaration, resolver)?
            }
            name if super::window_value_owner::operation(name).is_some() => {
                super::window_value_owner::definition(name, declaration, resolver)?
            }
            name if super::window_ntile_owner::operation(name).is_some() => {
                super::window_ntile_owner::definition(name, declaration, resolver)?
            }
            name if super::window_offset_owner::operation(name).is_some() => {
                super::window_offset_owner::definition(name, declaration, resolver)?
            }
            "abs" => super::abs_owner::definition(declaration, resolver)?,
            super::negation_owner::NAME => {
                super::negation_owner::definition(declaration, resolver)?
            }
            name if super::scalar_rows_owner::operation(name).is_some() => {
                super::scalar_rows_owner::definition(name, declaration, resolver)?
            }
            name if super::control_owner::operation(name).is_some() => {
                super::control_owner::definition(name, declaration, resolver)?
            }
            name if let Some(operation) = TrinoByteOp::from_name(name) => {
                super::string_binary::trino_definition(operation, name, declaration, resolver)?
            }
            name if let Some(operation) = super::json_sql::JsonFunction::from_name(name) => {
                super::parse_json_owner::definition(operation, declaration, resolver)?
            }
            "__json_canonical_key" => {
                super::json_canonical_owner::definition(declaration, resolver)?
            }
            name @ (super::like_escape_owner::BOOLEAN_NOT | super::like_escape_owner::LIKE) => {
                super::like_escape_owner::definition(name, declaration, resolver)?
            }
            name if super::string_measure_owner::operation(name).is_some() => {
                super::string_measure_owner::definition(name, declaration, resolver)?
            }
            name if super::string_case_owner::operation(name).is_some() => {
                super::string_case_owner::definition(name, declaration, resolver)?
            }
            name if super::string_concat_owner::operation(name).is_some() => {
                super::string_concat_owner::definition(name, declaration, resolver)?
            }
            name if super::string_trim_owner::operation(name).is_some() => {
                super::string_trim_owner::definition(name, declaration, resolver)?
            }
            name if super::string_translate_owner::operation(name).is_some() => {
                super::string_translate_owner::definition(name, declaration, resolver)?
            }
            name if super::string_url_encode_owner::operation(name).is_some() => {
                super::string_url_encode_owner::definition(name, declaration, resolver)?
            }
            name if super::string_substring_owner::operation(name).is_some() => {
                super::string_substring_owner::definition(name, declaration, resolver)?
            }
            name if super::string_locate_owner::operation(name).is_some() => {
                super::string_locate_owner::definition(name, declaration, resolver)?
            }
            name if super::string_initcap_owner::operation(name).is_some() => {
                super::string_initcap_owner::definition(name, declaration, resolver)?
            }
            name if super::string_pad_owner::operation(name).is_some() => {
                super::string_pad_owner::definition(name, declaration, resolver)?
            }
            name if super::string_replace_owner::operation(name).is_some() => {
                super::string_replace_owner::definition(name, declaration, resolver)?
            }
            name if super::string_split_part_owner::operation(name).is_some() => {
                super::string_split_part_owner::definition(name, declaration, resolver)?
            }
            name if super::string_concat_ws_owner::operation(name).is_some() => {
                super::string_concat_ws_owner::definition(name, declaration, resolver)?
            }
            "split" => super::string_split_owner::definition(&name, declaration, resolver)?,
            "slice" => super::array_slice_owner::definition(&name, declaration, resolver)?,
            "repeat" => {
                super::array_generation_owner::repeat_definition(&name, declaration, resolver)?
            }
            "array_sort" => super::array_order_owner::definition(
                &name,
                declaration,
                resolver,
                Some(super::collection_lambda::prepare_kernel),
            )?,
            name if super::array_order_owner::operation(name).is_some() => {
                super::array_order_owner::definition(name, declaration, resolver, None)?
            }
            name if super::array_relation_owner::operation(name).is_some() => {
                super::array_relation_owner::definition(name, declaration, resolver)?
            }
            "array_join" => super::array_join_owner::definition(&name, declaration, resolver)?,
            "__map_element_at" | "__map_subscript" | "element_at" => {
                super::map_element_at_owner::definition(&name, declaration, resolver)?
            }
            "__array_element_at" | super::array_element_at_owner::SUBSCRIPT_NAME => {
                super::array_element_at_owner::definition(&name, declaration, resolver)?
            }
            name if super::map_projection_owner::operation(name).is_some() => {
                super::map_projection_owner::definition(name, declaration, resolver)?
            }
            name if super::collection_cardinality_owner::operation(name).is_some() => {
                super::collection_cardinality_owner::definition(name, declaration, resolver)?
            }
            name if super::string_parse_url_owner::operation(name).is_some() => {
                super::string_parse_url_owner::definition(name, declaration, resolver)?
            }
            name if super::string_reverse_owner::operation(name).is_some() => {
                super::string_reverse_owner::definition(name, declaration, resolver)?
            }
            name if super::bit_shift_owner::operation(name).is_some() => {
                super::bit_shift_owner::definition(name, declaration, resolver)?
            }
            name if super::bitwise_owner::operation(name).is_some() => {
                super::bitwise_owner::definition(name, declaration, resolver)?
            }
            "rand" | "random" => super::rand_owner::definition(&name, declaration, resolver)?,
            "sleep" => super::sleep_owner::definition(declaration, resolver)?,
            name if super::numeric_elementary_owner::is_installed(name) => {
                super::numeric_elementary_owner::definition(name, declaration, resolver)?
            }
            name if super::numeric_binary_owner::operation(name).is_some() => {
                super::numeric_binary_owner::definition(name, declaration, resolver)?
            }
            name if super::numeric_unary_owner::operation(name).is_some() => {
                super::numeric_unary_owner::definition(name, declaration, resolver)?
            }
            _ => FunctionDefinition::bound_with_owner(
                &name,
                FunctionVisibility::Public,
                declaration,
                crate::FunctionBindingResolverOwner::fixed_scalar(Arc::new(resolver)),
                None,
            )?,
        };
        builder.register(definition)?;
    }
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
                "any_value" => Some(super::aggregate_any_value_owner::effects()),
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
                    novarocks_type_contract::FunctionIntrinsicRowError::NotRowEvaluated,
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
        if declaration.name == "any_value" {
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
            crate::FunctionBindingResolverOwner::borrowed_aggregate(Arc::clone(&resolver)),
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
                intrinsic_row_error: novarocks_type_contract::FunctionIntrinsicRowError::NoRowError,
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

pub fn build_builtin_engine_function_catalog() -> Result<EngineFunctionCatalog, FunctionCatalogError>
{
    let mut builder = EngineFunctionCatalogBuilder::new();
    contribute_builtin_functions(&mut builder)?;
    builder.seal_bound()
}

static BUILTIN_ENGINE_FUNCTION_CATALOG: LazyLock<EngineFunctionCatalog> = LazyLock::new(|| {
    build_builtin_engine_function_catalog().expect("builtin engine function catalog must be valid")
});

pub fn builtin_engine_function_catalog() -> &'static EngineFunctionCatalog {
    &BUILTIN_ENGINE_FUNCTION_CATALOG
}
/// Canonical set of volatile builtins.  Keep this list here rather than in
/// analyzer and optimizer copies.  The historical analyzer list was a strict
/// subset; SQLX-1 deliberately adopts the optimizer's full safety set.
///
/// "Volatile" covers two kinds of non-constant builtin, and both have to be
/// denied for the same reason: the optimizer must not evaluate them itself.
///
/// - Non-deterministic *value*: `rand`, `random`, `uuid` and the clock family
///   return a different answer per evaluation.
/// - Non-reproducible *side effect*: `sleep` returns a constant `true`, but its
///   whole observable behavior is the delay it imposes on the evaluating
///   thread. Classifying it `Immutable` let `FoldConstant` evaluate
///   `sleep(10)` on the frontend during logical normalization, which blocked
///   the planner for the sleep duration and then shipped a bare `true` to the
///   backends — the delay disappeared from execution entirely. This matches
///   the reference engine, which groups `sleep` with `rand`/`random`/`uuid`
///   rather than with the clock functions.
pub fn builtin_function_volatility(name: &str) -> FunctionVolatility {
    match name.to_ascii_lowercase().as_str() {
        "rand" | "random" | "uuid" | "sleep" => FunctionVolatility::Volatile,
        _ => FunctionVolatility::Immutable,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn original_builtin_state_law_matches_signature_port_declaration_and_selection() {
        use novarocks_type_contract::AggregateStateArgumentContract;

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
            let overload =
                AggregateOverloadIdentity::try_new(binding.selected.overload.as_str()).unwrap();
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

    fn resolve_exact_scalar(
        catalog: &EngineFunctionCatalog,
        name: &str,
        arguments: &[FunctionArgument],
    ) -> ResolvedFunctionBinding {
        catalog
            .resolve_bound_trusted(
                name,
                FunctionKind::Scalar,
                FunctionBindingRequest {
                    expected_result_type: None,
                    arguments,
                    logical_argument_count: arguments.len(),
                },
                crate::binding_test_control(),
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
                crate::binding_test_control(),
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
                crate::binding_test_control(),
            )
            .expect("sum binding");
        assert!(!scalar_result(&count).nullable());
        assert!(scalar_result(&sum).nullable());
    }

    #[test]
    fn literal_dependent_dynamic_scalars_freeze_exact_result_shapes() {
        let catalog = build_builtin_engine_function_catalog().expect("builtin catalog");
        let named = [
            value_argument(
                DataType::Utf8,
                false,
                Some(constant_binding_tests::utf8("left", false)),
            ),
            value_argument(DataType::Int64, false, None),
            value_argument(
                DataType::Utf8,
                false,
                Some(constant_binding_tests::utf8("right", false)),
            ),
            value_argument(DataType::Boolean, true, None),
        ];
        let named = resolve_exact_scalar(&catalog, "named_struct", &named);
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
                value_argument(
                    DataType::Int32,
                    false,
                    Some(constant_binding_tests::i32(2, false)),
                ),
            ],
        );
        assert_eq!(
            scalar_result(&rounded).data_type().clone(),
            DataType::Decimal128(19, 6)
        );

        let variant = resolve_exact_scalar(
            &catalog,
            "variant_get",
            &[
                FunctionArgument::Value {
                    value_type: FunctionValueType::try_with_logical_type(
                        DataType::LargeBinary,
                        false,
                        ValueLogicalType::Variant,
                    )
                    .unwrap(),
                    constant: None,
                },
                value_argument(
                    DataType::Utf8,
                    false,
                    Some(constant_binding_tests::utf8("$.x", false)),
                ),
                value_argument(
                    DataType::Utf8,
                    false,
                    Some(constant_binding_tests::utf8("BIGINT", false)),
                ),
            ],
        );
        assert_eq!(scalar_result(&variant).data_type().clone(), DataType::Int64);
    }

    #[test]
    fn rounding_catalogue_selects_only_trino_numeric_types_and_integer_digits() {
        let catalog = build_builtin_engine_function_catalog().unwrap();
        let cases = [
            (
                "round",
                DataType::Int16,
                Some(DataType::Int16),
                Some((DataType::Int16, DataType::Int16)),
            ),
            (
                "round",
                DataType::Float32,
                None,
                Some((DataType::Float32, DataType::Float32)),
            ),
            ("round", DataType::Float64, Some(DataType::Int64), None),
            ("round", DataType::Utf8, None, None),
            (
                "round",
                DataType::Null,
                None,
                Some((DataType::Int8, DataType::Int8)),
            ),
            (
                "round",
                DataType::Decimal128(18, 6),
                None,
                Some((DataType::Decimal128(18, 6), DataType::Decimal128(13, 0))),
            ),
            (
                "truncate",
                DataType::Int32,
                Some(DataType::Int16),
                Some((DataType::Decimal128(10, 0), DataType::Decimal128(10, 0))),
            ),
            ("truncate", DataType::Float64, Some(DataType::Int32), None),
            (
                "truncate",
                DataType::Float64,
                None,
                Some((DataType::Float64, DataType::Float64)),
            ),
            (
                "truncate",
                DataType::Null,
                None,
                Some((DataType::Decimal128(1, 0), DataType::Decimal128(1, 0))),
            ),
        ];
        for (name, source, digits, expected) in cases {
            let mut arguments = vec![value_argument(source, true, None)];
            if let Some(digits) = digits {
                arguments.push(value_argument(digits, true, None));
            }
            let request = FunctionBindingRequest {
                expected_result_type: None,
                arguments: &arguments,
                logical_argument_count: arguments.len(),
            };
            let result = catalog.resolve_bound_user(
                name,
                FunctionKind::Scalar,
                request,
                crate::binding_test_control(),
            );
            let Some((formal, expected)) = expected else {
                assert!(matches!(
                    result,
                    Err(FunctionBindingError::NoMatchingOverload)
                ));
                continue;
            };
            let binding = result.unwrap();
            assert_eq!(
                scalar_result(&binding),
                &FunctionValueType::new(expected, true)
            );
            let mut coerced = vec![value_argument(formal, true, None)];
            if arguments.len() == 2 {
                coerced.push(value_argument(DataType::Int32, true, None));
            }
            let exact_types = coerced
                .iter()
                .map(FunctionArgument::argument_type)
                .collect::<Vec<_>>();
            assert_eq!(
                binding.selected.argument_types.as_ref(),
                exact_types.as_slice()
            );
            let control = crate::binding_test_control();
            if arguments
                .iter()
                .map(FunctionArgument::argument_type)
                .ne(exact_types)
            {
                assert!(matches!(
                    catalog.validate_bound(&binding, request, control),
                    Err(FunctionBindingError::InvalidBinding(_))
                ));
            }
            let exact_request = FunctionBindingRequest {
                arguments: &coerced,
                ..request
            };
            let finalized = catalog
                .select_exact_overload_observed(
                    &binding.function_id,
                    binding.kind,
                    &binding.selected.overload,
                    exact_request,
                    control,
                )
                .unwrap();
            assert_eq!(finalized.as_ref(), &binding.selected);
            catalog
                .validate_bound(&binding, exact_request, control)
                .unwrap();
        }
    }

    #[test]
    fn rounding_catalogue_has_one_result_author_and_refuses_forged_frozen_scale() {
        let catalog = build_builtin_engine_function_catalog().unwrap();
        for (name, precision) in [("round", 19), ("truncate", 18)] {
            for digits in [2, -1, 128, 256, 258] {
                let arguments = [
                    value_argument(DataType::Decimal128(18, 6), false, None),
                    value_argument(
                        DataType::Int32,
                        false,
                        Some(constant_binding_tests::i32(digits, false)),
                    ),
                ];
                let expected_override = FunctionValueType::new(DataType::Int32, false);
                let request = FunctionBindingRequest {
                    expected_result_type: Some(&expected_override),
                    arguments: &arguments,
                    logical_argument_count: 2,
                };
                let mut binding = catalog
                    .resolve_bound_user(
                        name,
                        FunctionKind::Scalar,
                        request,
                        crate::binding_test_control(),
                    )
                    .unwrap();
                assert_eq!(
                    scalar_result(&binding),
                    &FunctionValueType::new(DataType::Decimal128(precision, 6), false)
                );
                catalog
                    .validate_bound(&binding, request, crate::binding_test_control())
                    .unwrap();
                binding.selected.result_type = FunctionResultType::Scalar(FunctionValueType::new(
                    DataType::Decimal128(precision, 5),
                    false,
                ));
                assert!(
                    catalog
                        .validate_bound(&binding, request, crate::binding_test_control())
                        .is_err(),
                    "{name} must refuse a foreign result scale"
                );
            }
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
            novarocks_type_contract::FunctionIntrinsicRowError::NoRowError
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
                novarocks_type_contract::FunctionParameterTypes::from_pure_boxed(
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

    #[test]
    fn abs_exact_bindings_freeze_input_and_result_widths() {
        let catalog = build_builtin_engine_function_catalog().expect("builtin catalog");
        for (input, output) in [
            (DataType::Int8, DataType::Int8),
            (DataType::Int16, DataType::Int16),
            (DataType::Int32, DataType::Int32),
            (DataType::Int64, DataType::Int64),
            (DataType::Float32, DataType::Float32),
            (DataType::Float64, DataType::Float64),
            (DataType::Decimal128(18, 3), DataType::Decimal128(18, 3)),
        ] {
            for nullable in [false, true] {
                let source_type = if input == DataType::FixedSizeBinary(16) {
                    FunctionValueType::try_with_logical_type(
                        input.clone(),
                        nullable,
                        ValueLogicalType::LargeInt,
                    )
                    .unwrap()
                } else {
                    FunctionValueType::from_legacy_declared_projection(input.clone(), nullable)
                };
                let arguments = [FunctionArgument::Value {
                    value_type: source_type.clone(),
                    constant: None,
                }];
                let binding = resolve_exact_scalar(&catalog, "abs", &arguments);
                assert_eq!(scalar_result(&binding).data_type().clone(), output);
                assert_eq!(scalar_result(&binding).nullable(), nullable);
                assert_eq!(
                    binding.selected.argument_types.as_ref(),
                    &[FunctionArgumentType::Value(source_type)]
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
                    .expect("the frozen ABS profile must validate without changing the input type");
            }
        }
    }

    #[test]
    fn negative_is_lowered_only_with_no_legacy_signature() {
        assert_eq!(
            resolver::resolve_scalar_function_signature("negative", &[DataType::Int32]),
            Err(ResolveError::UnknownFunction)
        );
        assert!(matches!(
            builtin_disposition("negative"),
            Some(BuiltinDisposition::LoweredOnly)
        ));
    }

    #[test]
    fn two_stage_collection_selection_keeps_all_eight_installed_overloads() {
        let catalog = builtin_engine_function_catalog();
        let integer = FunctionValueType::new(DataType::Int32, false);
        let list = FunctionValueType::new(
            DataType::List(Arc::new(arrow_schema::Field::new(
                "item",
                DataType::Int32,
                true,
            ))),
            false,
        );
        let map = FunctionValueType::new(
            DataType::Map(
                Arc::new(arrow_schema::Field::new(
                    "entries",
                    DataType::Struct(
                        [
                            Arc::new(arrow_schema::Field::new("key", DataType::Int32, false)),
                            Arc::new(arrow_schema::Field::new("value", DataType::Int32, true)),
                        ]
                        .into(),
                    ),
                    false,
                )),
                false,
            ),
            false,
        );
        let boolean = FunctionValueType::new(DataType::Boolean, false);
        let control = crate::binding_test_control();
        for (name, value, arity, body) in [
            ("any_match", &list, 1, &boolean),
            ("all_match", &list, 1, &boolean),
            ("filter", &list, 1, &boolean),
            ("transform", &list, 1, &integer),
            ("array_sort", &list, 2, &integer),
            ("map_filter", &map, 2, &boolean),
            ("transform_keys", &map, 2, &integer),
            ("transform_values", &map, 2, &integer),
        ] {
            let argument = FunctionArgument::Value {
                value_type: value.clone(),
                constant: None,
            };
            let candidate = catalog
                .begin_higher_order_binding(name, 0, &argument, 1, arity, control)
                .unwrap();
            assert_eq!(candidate.parameter_types().len(), arity);
            let arguments = [
                FunctionArgument::Value {
                    value_type: candidate.collection_target().clone(),
                    constant: None,
                },
                FunctionArgument::Lambda {
                    parameter_types: candidate.parameter_types().clone(),
                    result_type: body.clone(),
                },
            ];
            let selected = catalog
                .finish_higher_order_binding(
                    &candidate,
                    FunctionBindingRequest {
                        arguments: &arguments,
                        logical_argument_count: 2,
                        expected_result_type: None,
                    },
                    control,
                )
                .unwrap();
            assert_eq!(&selected.selected.overload, candidate.overload());
            assert_eq!(
                selected.admitted_execution_abi,
                Some(crate::PureKernelAbi::HigherOrderV1)
            );
        }
    }

    #[test]
    fn mv_state_scalar_owners_validate_their_original_argument_channels() {
        let catalog = builtin_engine_function_catalog();
        let control = crate::binding_test_control();
        let select = |name, arguments: &[FunctionArgument]| {
            catalog.resolve_bound_user(
                name,
                FunctionKind::Scalar,
                FunctionBindingRequest {
                    arguments,
                    logical_argument_count: arguments.len(),
                    expected_result_type: None,
                },
                control,
            )
        };
        for (name, arguments) in [
            (
                "count_state_union",
                vec![
                    value_argument(DataType::Binary, false, None),
                    value_argument(DataType::LargeBinary, false, None),
                ],
            ),
            (
                "avg_state_visible",
                vec![
                    value_argument(DataType::Binary, false, None),
                    value_argument(DataType::Binary, false, None),
                    value_argument(DataType::Int64, false, None),
                    value_argument(DataType::Float64, true, None),
                ],
            ),
            (
                "state_all_zero",
                vec![value_argument(DataType::Int64, false, None)],
            ),
            (
                "mv_group_row_id",
                vec![
                    value_argument(DataType::Int32, false, None),
                    value_argument(DataType::Utf8, false, None),
                ],
            ),
        ] {
            select(name, &arguments).unwrap_or_else(|error| panic!("{name}: {error}"));
        }
        for (name, arguments) in [
            ("mv_group_row_id", vec![]),
            (
                "count_state_visible",
                vec![value_argument(DataType::Utf8, false, None)],
            ),
            (
                "count_state_visible",
                vec![value_argument(DataType::Null, true, None)],
            ),
            (
                "state_all_zero",
                vec![value_argument(DataType::Int32, false, None)],
            ),
            (
                "avg_state_visible",
                vec![
                    value_argument(DataType::Binary, false, None),
                    value_argument(DataType::Binary, false, None),
                    value_argument(DataType::Int32, false, None),
                ],
            ),
        ] {
            assert!(
                matches!(
                    select(name, &arguments),
                    Err(FunctionBindingError::NoMatchingOverload)
                ),
                "{name}"
            );
        }
    }

    #[test]
    fn abs_exact_binding_rejects_a_stale_promoted_integer_result() {
        let catalog = build_builtin_engine_function_catalog().expect("builtin catalog");
        for input in [
            DataType::Int8,
            DataType::Int16,
            DataType::Int32,
            DataType::Int64,
        ] {
            let arguments = [value_argument(input.clone(), true, None)];
            let mut binding = resolve_exact_scalar(&catalog, "abs", &arguments);
            binding.selected.result_type = FunctionResultType::Scalar(
                FunctionValueType::from_legacy_declared_projection(DataType::Float64, true),
            );
            assert!(
                catalog
                    .validate_bound(
                        &binding,
                        FunctionBindingRequest {
                            expected_result_type: None,
                            arguments: &arguments,
                            logical_argument_count: 1,
                        },
                        crate::binding_test_control()
                    )
                    .is_err(),
                "a stale changed-width result must fail exact catalog validation before encoding"
            );
        }
    }
    #[test]
    fn selected_builtin_row_effects_follow_exact_implementation_contract() {
        use novarocks_type_contract::FunctionIntrinsicRowError as Own;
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
            let bound = resolve_exact_scalar(&catalog, name, &arguments);
            assert_eq!(bound.semantics.intrinsic_row_error, expected, "{name}");
            catalog
                .validate_bound(
                    &bound,
                    FunctionBindingRequest {
                        expected_result_type: None,
                        arguments: &arguments,
                        logical_argument_count: arguments.len(),
                    },
                    crate::binding_test_control(),
                )
                .unwrap();
        }
    }

    #[test]
    fn array_ordering_binding_closes_comparator_domain() {
        use novarocks_type_contract::{
            TemporalPrecision, TemporalType, ValueKind, ValueLayout, ValueTypeRef,
            ValueTypeStorageLifetime,
        };

        let catalog = build_builtin_engine_function_catalog().unwrap();
        let list = |ty| DataType::List(Arc::new(arrow_schema::Field::new("item", ty, true)));
        let row = |ty| DataType::Struct(vec![arrow_schema::Field::new("x", ty, true)].into());
        let map = DataType::Map(
            Arc::new(arrow_schema::Field::new(
                "entries",
                DataType::Struct(
                    vec![
                        arrow_schema::Field::new("key", DataType::Int64, false),
                        arrow_schema::Field::new("value", DataType::Int64, true),
                    ]
                    .into(),
                ),
                false,
            )),
            false,
        );
        for ty in [map.clone(), row(list(map))] {
            for name in ["array_sort", "array_min", "array_max"] {
                let arguments = [value_argument(list(ty.clone()), true, None)];
                assert!(
                    matches!(
                        catalog.resolve_bound_user(
                            name,
                            FunctionKind::Scalar,
                            FunctionBindingRequest {
                                expected_result_type: None,
                                arguments: &arguments,
                                logical_argument_count: arguments.len(),
                            },
                            crate::binding_test_control(),
                        ),
                        Err(FunctionBindingError::NoMatchingOverload)
                    ),
                    "{name}"
                );
            }
        }
        let mut supported = [
            DataType::Null,
            DataType::Int8,
            DataType::Date32,
            DataType::Decimal128(38, 2),
            DataType::FixedSizeBinary(16),
            list(row(DataType::Int64)),
            row(list(DataType::Int64)),
        ]
        .into_iter()
        .map(|item| FunctionValueType::from_legacy_declared_projection(item, true))
        .collect::<Vec<_>>();
        for temporal in [
            TemporalType::TimeWithTimeZone(TemporalPrecision::PICOSECONDS),
            TemporalType::TimestampWithTimeZone(TemporalPrecision::PICOSECONDS),
        ] {
            let storage = ValueTypeStorageLifetime::pure();
            supported.push(
                FunctionValueType::try_from_value(
                    ValueTypeRef::try_new(ValueKind::Temporal(temporal), true, storage.clone())
                        .unwrap(),
                    ValueLayout::try_new(&temporal.carrier(), storage).unwrap(),
                )
                .unwrap(),
            );
        }
        for item in supported {
            let array = declared_list(&item, true).unwrap();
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
                        crate::binding_test_control(),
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
        let list = |ty| DataType::List(Arc::new(arrow_schema::Field::new("item", ty, true)));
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
                    crate::binding_test_control(),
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
                    crate::binding_test_control(),
                )
                .unwrap();
        }
        for (name, types) in [
            ("flatten", vec![list(DataType::Int64)]),
            ("repeat", vec![DataType::Int64]),
            ("zip", vec![]),
            ("zip", vec![DataType::Int64]),
            ("zip", vec![list(DataType::Int64)]),
            ("zip", vec![list(DataType::Int64); 6]),
            ("array_intersect", vec![list(DataType::Int64)]),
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
                        crate::binding_test_control()
                    )
                    .is_err(),
                "{name}"
            );
        }
        for name in ["contains_sequence", "arrays_overlap"] {
            let arguments = [
                value_argument(list(DataType::Int32), true, None),
                value_argument(list(DataType::Int64), true, None),
            ];
            let bound = resolve_exact_scalar(&catalog, name, &arguments);
            for arg in bound.selected.argument_types.iter() {
                let FunctionArgumentType::Value(arg) = arg else {
                    panic!("array predicate argument")
                };
                assert_eq!(arg.data_type(), &list(DataType::Int64));
            }
            let incompatible = [
                value_argument(list(DataType::Date32), true, None),
                value_argument(list(DataType::Utf8), true, None),
            ];
            assert!(matches!(
                catalog.resolve_bound_user(
                    name,
                    FunctionKind::Scalar,
                    FunctionBindingRequest {
                        expected_result_type: None,
                        arguments: &incompatible,
                        logical_argument_count: 2
                    },
                    crate::binding_test_control(),
                ),
                Err(FunctionBindingError::NoMatchingOverload)
            ));
        }
    }
    #[test]
    fn selected_array_domain_is_checked_after_argument_widening() {
        let catalog = build_builtin_engine_function_catalog().unwrap();
        let list = |ty| DataType::List(Arc::new(arrow_schema::Field::new("item", ty, true)));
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
                        crate::binding_test_control()
                    )
                    .is_err(),
                "{name}"
            );
        }
    }
    #[test]
    fn selected_array_ordering_retains_null_only_and_empty_profiles() {
        let catalog = build_builtin_engine_function_catalog().unwrap();
        let list = |ty| DataType::List(Arc::new(arrow_schema::Field::new("item", ty, true)));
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
                    crate::binding_test_control(),
                )
                .unwrap();
            assert_eq!(
                bound.semantics.intrinsic_row_error,
                novarocks_type_contract::FunctionIntrinsicRowError::NoRowError
            );
        }
    }
}

#[cfg(test)]
#[path = "value_binding_tests.rs"]
mod value_binding_tests;

fn nullable_arguments(
    indices: impl Iterator<Item = usize>,
    all: bool,
    nullable: &impl Fn(usize) -> bool,
    work: &mut CompileCheckpoints<'_>,
) -> Result<bool, FunctionBindingError> {
    for index in indices {
        work.step()?;
        let value = nullable(index);
        if value != all {
            return Ok(value);
        }
    }
    Ok(all)
}

fn dynamic_values_with_creation<'a, H>(
    request: FunctionBindingRequest<'a>,
    work: &mut CompileCheckpoints<'_>,
    creation: Option<&mut dyn novarocks_type_contract::ValueSchemaCreationScope<H>>,
) -> Result<Vec<&'a FunctionValueType>, FunctionBindingCreationFailure<H>> {
    with_binding_creation(creation, work, |cx| {
        cx.array::<&FunctionValueType>(request.arguments.len())
    })?;
    let mut result = Vec::with_capacity(request.arguments.len());
    for argument in request.arguments {
        work.step()?;
        match argument {
            FunctionArgument::Value { value_type, .. } => result.push(value_type),
            _ => return Err(FunctionBindingError::NoMatchingOverload.into()),
        }
    }
    Ok(result)
}

fn observed_all<T>(
    values: impl Iterator<Item = T>,
    mut test: impl FnMut(T) -> bool,
    work: &mut CompileCheckpoints<'_>,
) -> Result<bool, FunctionBindingError> {
    for value in values {
        work.step()?;
        if !test(value) {
            return Ok(false);
        }
    }
    Ok(true)
}

#[cfg(test)]
#[path = "constant_binding_tests.rs"]
pub(super) mod constant_binding_tests;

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
    let native = build_builtin_engine_function_catalog().unwrap();
    let original = native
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
    build_builtin_engine_function_catalog().unwrap()
}

/// Cross-crate transport probes borrow the REAL ARRAY dynamic declaration and
/// resolver. This private catalogue is not a public supported capability.
#[cfg(novarocks_dev_controls)]
pub fn array_projection_diagnostic_private_test_catalog() -> EngineFunctionCatalog {
    let (raw, resolver) = dynamic_definition_parts("__array_struct_subfield").unwrap();
    let declaration = FunctionBindingDeclaration::try_new(
        raw.function_id().clone(),
        raw.kind(),
        raw.overloads().iter().cloned().map(|mut overload| {
            overload.effects = Some(super::array_invocation_diagnostic_probe_owner::effects());
            overload
        }),
    )
    .unwrap();
    let mut builder = EngineFunctionCatalogBuilder::new();
    builder
        .register(
            super::array_invocation_diagnostic_probe_owner::definition(
                "__array_struct_subfield",
                declaration,
                resolver,
            )
            .unwrap(),
        )
        .unwrap();
    let original = build_builtin_engine_function_catalog().unwrap();
    builder
        .register(
            original
                .definition("if", FunctionKind::Scalar)
                .unwrap()
                .clone(),
        )
        .unwrap();
    builder.seal().unwrap()
}

#[cfg(test)]
mod aggregate_recipe_tests {
    use super::*;
    use novarocks_type_contract::{CompileControlError, CompilePhase, ValueKind};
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
            novarocks_type_contract::ValueTypeRef::try_new(
                ValueKind::List(json.with_nullable(false).unwrap().value_type().clone()),
                true,
                novarocks_type_contract::ValueTypeStorageLifetime::pure(),
            )
            .unwrap(),
            novarocks_type_contract::ValueLayout::try_new(
                &DataType::List(Arc::new(arrow_schema::Field::new(
                    "item",
                    DataType::LargeBinary,
                    false,
                ))),
                novarocks_type_contract::ValueTypeStorageLifetime::pure(),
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

#[cfg(test)]
mod explicit_domain_owner_regression_tests {
    use super::*;
    fn resolve(
        catalog: &EngineFunctionCatalog,
        name: &str,
        kind: FunctionKind,
        arguments: &[FunctionArgument],
    ) -> ResolvedFunctionBinding {
        catalog
            .resolve_bound_user(
                name,
                kind,
                FunctionBindingRequest {
                    arguments,
                    logical_argument_count: arguments.len(),
                    expected_result_type: None,
                },
                crate::binding_test_control(),
            )
            .unwrap()
    }
    #[test]
    fn actual_scalar_catalog_replay_refuses_child_null_drift_in_both_directions() {
        let catalog = build_builtin_engine_function_catalog().unwrap();
        for nullable in [false, true] {
            let list = |item_null| {
                FunctionValueType::new(
                    DataType::List(Arc::new(arrow_schema::Field::new(
                        "item",
                        DataType::Int64,
                        item_null,
                    ))),
                    false,
                )
            };
            let args = [FunctionArgument::Value {
                value_type: list(nullable),
                constant: None,
            }];
            let bound = resolve(&catalog, "cardinality", FunctionKind::Scalar, &args);
            catalog
                .validate_bound(
                    &bound,
                    FunctionBindingRequest {
                        arguments: &args,
                        logical_argument_count: 1,
                        expected_result_type: None,
                    },
                    crate::binding_test_control(),
                )
                .unwrap();
            let mut changed = bound.clone();
            let mut declarations = changed.selected.argument_types.as_slice().to_vec();
            declarations[0] = FunctionArgumentType::Value(list(!nullable));
            changed.selected.argument_types =
                novarocks_type_contract::FunctionArgumentTypes::from_pure_boxed(
                    declarations.into_boxed_slice(),
                );
            assert_eq!(bound.selected.result_type, changed.selected.result_type);
            assert!(
                catalog
                    .validate_bound(
                        &changed,
                        FunctionBindingRequest {
                            arguments: &args,
                            logical_argument_count: 1,
                            expected_result_type: None
                        },
                        crate::binding_test_control()
                    )
                    .is_err(),
                "nullable={nullable}"
            );
        }
    }
}

#[cfg(test)]
#[path = "scalar_type_recipe_tests.rs"]
mod scalar_type_recipe_tests;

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
