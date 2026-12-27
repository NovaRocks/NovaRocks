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

use novarocks_scalar_types::FunctionEffectDeclaration;
use std::sync::Arc;

use arrow_schema::DataType;
use novarocks_functions::{
    AggregateBindingDeclaration, AggregateOverloadIdentity, AggregateSignatureResolver,
    AggregateStateFormatIdentity, EngineFunctionCatalogBuilder, FunctionArgument,
    FunctionArgumentType, FunctionBindingDeclaration, FunctionBindingError, FunctionBindingRequest,
    FunctionBindingResolver, FunctionBindingSelection, FunctionCatalogError, FunctionDefinition,
    FunctionId, FunctionKind, FunctionOverloadId, FunctionPublicSignature, FunctionResolutionError,
    FunctionResultType, FunctionVisibility, ResolvedAggregateSignature,
};

use novarocks_functions::authoring::fixed::request_types_with_constants;
use novarocks_functions::binding_control;

use novarocks_scalar_types::{CompileCheckpoints, PureCompileControl, ValueLogicalType};

use novarocks_functions::authoring::{
    FunctionDependency, Implementation, ProtocolOverload, register_overloads,
};
use novarocks_functions::{
    AggregateOverloadFacts, AggregateSemantics, PureImplementationDeclaration,
    PureImplementationId, PureKernelAbi,
};

type Build = fn(
    &str,
    FunctionBindingDeclaration,
    Arc<AggregateResolver>,
) -> Result<FunctionDefinition, FunctionCatalogError>;

#[derive(Clone, Copy, PartialEq)]
enum AggregateVariant {
    Primary,
    TopN,
    VariantKeys,
    /// Every logical argument must have this exact physical scalar type.
    Uniform(&'static DataType, ValueLogicalType),
    Physical(&'static [DataType]),
    QDigestBuild(&'static DataType, ValueLogicalType),
    QDigestMerge,
}

#[derive(Clone, Copy)]
pub(super) struct Aggregate {
    name: &'static str,
    signature: &'static str,
    min_args: usize,
    max_args: usize,
    display: &'static [(&'static str, &'static str)],
    description: &'static str,
    visibility: FunctionVisibility,
    semantics: Option<AggregateSemantics>,
    distinct: Option<&'static str>,
    variant: AggregateVariant,
    ordered: bool,
    nullable: bool,
    state_nullable: bool,
    state_contract: novarocks_scalar_types::AggregateStateArgumentContract,
    state_version: &'static str,
}

impl Aggregate {
    pub(super) fn exact(name: &'static str, args: usize, signature: &'static str) -> Self {
        Self::ranged(name, args, args, signature)
    }
    pub(super) fn ranged(
        name: &'static str,
        min_args: usize,
        max_args: usize,
        signature: &'static str,
    ) -> Self {
        Self {
            name,
            min_args,
            max_args,
            signature,
            display: &[],
            description: "",
            visibility: FunctionVisibility::Public,
            semantics: None,
            distinct: None,
            variant: AggregateVariant::Primary,
            ordered: false,
            nullable: true,
            state_nullable: true,
            state_contract: novarocks_scalar_types::AggregateStateArgumentContract::ExactSignature,
            state_version: "state-v1",
        }
    }
    pub(super) fn display(mut self, forms: &'static [(&'static str, &'static str)]) -> Self {
        self.display = forms;
        self
    }
    pub(super) fn description(mut self, text: &'static str) -> Self {
        self.description = text;
        self
    }
    pub(super) fn hidden(mut self) -> Self {
        self.visibility = FunctionVisibility::Hidden;
        self
    }
    pub(super) fn meaning(mut self, meaning: AggregateSemantics) -> Self {
        self.semantics = Some(meaning);
        self
    }
    pub(super) fn distinct(mut self, target: &'static str) -> Self {
        self.distinct = Some(target);
        self
    }
    pub(super) fn ordered(mut self) -> Self {
        self.ordered = true;
        self
    }
    pub(super) fn required(mut self) -> Self {
        self.nullable = false;
        self.state_nullable = false;
        self
    }
    pub(super) fn nullable_state(mut self) -> Self {
        self.state_nullable = true;
        self
    }
    pub(super) fn independent_root(mut self) -> Self {
        self.state_contract =
            novarocks_scalar_types::AggregateStateArgumentContract::ValueRootNullabilityIndependent;
        self
    }
    pub(super) fn state(mut self, version: &'static str) -> Self {
        self.state_version = version;
        self
    }
    pub(super) fn top_n(mut self) -> Self {
        self.variant = AggregateVariant::TopN;
        self.state("top-n-state-v1")
    }
    pub(super) fn uniform(mut self, input: &'static DataType) -> Self {
        self.variant = AggregateVariant::Uniform(input, ValueLogicalType::Physical);
        self
    }
    pub(super) fn variant_keys(mut self) -> Self {
        self.variant = AggregateVariant::VariantKeys;
        self.state("variant-key-state-v1")
    }
    pub(super) fn nominal_input(mut self, input: ValueLogicalType) -> Self {
        self.variant = AggregateVariant::Uniform(&DataType::Binary, input);
        self
    }
    pub(super) fn required_state(mut self) -> Self {
        self.state_nullable = false;
        self
    }
    pub(super) fn physical(mut self, inputs: &'static [DataType]) -> Self {
        self.variant = AggregateVariant::Physical(inputs);
        self
    }
    pub(super) fn qdigest_build(
        mut self,
        input: &'static DataType,
        result: ValueLogicalType,
    ) -> Self {
        self.variant = AggregateVariant::QDigestBuild(input, result);
        self
    }
    pub(super) fn qdigest_merge(mut self) -> Self {
        self.variant = AggregateVariant::QDigestMerge;
        self
    }
    fn output_domain(&self, request: FunctionBindingRequest<'_>) -> ValueLogicalType {
        match self.variant {
            AggregateVariant::QDigestBuild(_, result) => return result,
            AggregateVariant::QDigestMerge => {
                let FunctionArgument::Value { value_type, .. } = &request.arguments[0] else {
                    unreachable!("validated digest input")
                };
                return value_type.logical_type();
            }
            _ => {}
        }
        match self.semantics {
            Some(AggregateSemantics::ApproxSet | AggregateSemantics::MergeHyperLogLog) => {
                ValueLogicalType::HyperLogLog
            }
            Some(AggregateSemantics::MakeSetDigest | AggregateSemantics::MergeSetDigest) => {
                ValueLogicalType::SetDigest
            }
            Some(AggregateSemantics::TDigestAgg | AggregateSemantics::MergeTDigest) => {
                ValueLogicalType::TDigest
            }
            _ => ValueLogicalType::Physical,
        }
    }
    fn is_top_n(&self) -> bool {
        self.variant == AggregateVariant::TopN
    }
    fn operation(&self) -> &'static str {
        match (self.variant, self.name) {
            (AggregateVariant::QDigestMerge, _) => "merge_qdigest",
            (_, "merge") if self.semantics == Some(AggregateSemantics::MergeTDigest) => {
                "merge_tdigest"
            }
            (AggregateVariant::TopN, "min") => "min_n",
            (AggregateVariant::TopN, "max") => "max_n",
            (_, "merge") if self.semantics == Some(AggregateSemantics::MergeHyperLogLog) => {
                "merge_hyperloglog"
            }
            _ => self.name,
        }
    }
    pub(super) fn installed(
        self,
        effects: FunctionEffectDeclaration,
        abi: PureKernelAbi,
    ) -> Result<ProtocolOverload<Self>, FunctionCatalogError> {
        let version = match self.variant {
            AggregateVariant::Primary
            | AggregateVariant::Physical(_)
            | AggregateVariant::Uniform(..) => "selected-v1",
            AggregateVariant::QDigestBuild(..) | AggregateVariant::QDigestMerge => {
                "qdigest-selected-v1"
            }
            AggregateVariant::TopN => "top-n-selected-v1",
            AggregateVariant::VariantKeys => "variant-key-selected-v1",
        };
        self.entry(Implementation::Installed {
            effects,
            abi,
            implementation: PureImplementationId::try_new(format!(
                "builtin.aggregate/{}/{version}",
                self.name
            ))?,
        })
    }
    pub(super) fn entry(
        self,
        implementation: Implementation,
    ) -> Result<ProtocolOverload<Self>, FunctionCatalogError> {
        let state_format = AggregateStateFormatIdentity::try_new(format!(
            "novarocks/{}/{}",
            self.name, self.state_version
        ))
        .map_err(|error| FunctionCatalogError::InvalidStableIdentity {
            subject: "aggregate state format",
            value: error.to_string().into(),
        })?;
        Ok(ProtocolOverload {
            variant: self,
            signature: self.signature.into(),
            result_pattern: "derived".into(),
            display: self
                .display
                .iter()
                .map(|&(args, result)| FunctionPublicSignature::new(args, result, self.description))
                .collect(),
            implementation,
            aggregate: Some((
                AggregateBindingDeclaration {
                    state_argument_contract: self.state_contract,
                    intermediate_pattern: "derived".into(),
                    state_format,
                },
                AggregateOverloadFacts {
                    semantics: self.semantics,
                    dependencies: Vec::new(),
                },
            )),
        })
    }
    pub(super) fn install(
        self,
        builder: &mut EngineFunctionCatalogBuilder,
        effects: FunctionEffectDeclaration,
        abi: PureKernelAbi,
        build: Build,
    ) -> Result<(), FunctionCatalogError> {
        install(builder, [self.installed(effects, abi)?], build)
    }
}

pub(super) fn install(
    builder: &mut EngineFunctionCatalogBuilder,
    entries: impl IntoIterator<Item = ProtocolOverload<Aggregate>>,
    build: Build,
) -> Result<(), FunctionCatalogError> {
    let (declaration, resolver) = parts(entries)?;
    builder.register(build(resolver.variants[0].name, declaration, resolver)?)
}

pub(super) fn parts(
    entries: impl IntoIterator<Item = ProtocolOverload<Aggregate>>,
) -> Result<(FunctionBindingDeclaration, Arc<AggregateResolver>), FunctionCatalogError> {
    let entries = entries.into_iter().collect::<Vec<_>>();
    let first = entries
        .first()
        .expect("an aggregate registration has a primary overload")
        .variant;
    if entries.iter().any(|entry| {
        entry.variant.name != first.name || entry.variant.visibility != first.visibility
    }) {
        return Err(FunctionCatalogError::InvalidStableIdentity {
            subject: "aggregate name or visibility",
            value: first.name.into(),
        });
    }
    let distinct = first.distinct.map(|target| FunctionDependency {
        function: FunctionId::try_new(target).expect("static DISTINCT target"),
        kind: FunctionKind::Aggregate,
        overload: None,
        arguments: |request| Ok(request.arguments),
    });
    let registered = register_overloads(
        first.name,
        FunctionKind::Aggregate,
        first.visibility,
        entries,
        distinct,
    )?;
    let variants = registered
        .variants
        .into_iter()
        .map(|(key, signature)| {
            let state = registered
                .declaration
                .overloads()
                .iter()
                .find(|entry| entry.identity == key)
                .and_then(|entry| entry.aggregate.as_ref())
                .expect("registered aggregate state")
                .state_format
                .clone();
            Profile {
                key,
                signature,
                state,
            }
        })
        .collect();
    let resolver = Arc::new(AggregateResolver {
        variants,
        implementations: registered.implementations.into_boxed_slice(),
    });
    Ok((registered.declaration, resolver))
}

struct Profile {
    key: FunctionOverloadId,
    signature: Aggregate,
    state: AggregateStateFormatIdentity,
}
impl std::ops::Deref for Profile {
    type Target = Aggregate;
    fn deref(&self) -> &Aggregate {
        &self.signature
    }
}

pub(crate) struct AggregateResolver {
    variants: Box<[Profile]>,
    pub(super) implementations: Box<[PureImplementationDeclaration]>,
}
impl AggregateResolver {
    pub(super) fn primary_semantics(&self) -> Option<AggregateSemantics> {
        self.variants[0].semantics
    }
    pub(super) fn overload_for(&self, semantics: AggregateSemantics) -> &FunctionOverloadId {
        &self
            .variants
            .iter()
            .find(|v| v.semantics == Some(semantics))
            .expect("registered aggregate semantics")
            .key
    }
    pub(super) fn visibility(&self) -> FunctionVisibility {
        self.variants[0].visibility
    }
    pub(super) fn primary_state(&self) -> AggregateStateFormatIdentity {
        self.variants[0].state.clone()
    }
    pub(super) fn state(&self, key: &FunctionOverloadId) -> Option<AggregateStateFormatIdentity> {
        self.variants
            .iter()
            .find(|profile| &profile.key == key)
            .map(|profile| profile.state.clone())
    }
    pub(super) fn top_n_key(&self) -> &FunctionOverloadId {
        &self
            .variants
            .iter()
            .find(|profile| profile.is_top_n())
            .expect("extremum has a Top N variant")
            .key
    }
    fn logical(&self, arity: usize) -> &Profile {
        self.variants
            .iter()
            .find(|profile| profile.is_top_n() && arity == profile.min_args)
            .unwrap_or(&self.variants[0])
    }
    fn for_arguments(
        &self,
        arity: usize,
        arguments: crate::aggregate_types::AggregateTypeArguments<'_>,
    ) -> Option<&Profile> {
        let primary = self.logical(arity);
        if !matches!(
            primary.variant,
            AggregateVariant::Uniform(..)
                | AggregateVariant::Physical(_)
                | AggregateVariant::QDigestBuild(..)
                | AggregateVariant::QDigestMerge
        ) {
            return Some(primary);
        }
        self.variants.iter().find(|profile| {
            if arity != profile.min_args
                || arguments.len() < arity
                || (!profile.ordered && arguments.len() != arity)
            {
                return false;
            }
            match profile.variant {
                AggregateVariant::Physical(types) => types.len() == arity && types.iter().enumerate().all(|(i, expected)| {
                    arguments.data_type(i) == Some(expected)
                        && arguments.value_type(i).is_none_or(|v| matches!(v.value_type().kind(), novarocks_scalar_types::ValueKind::Scalar(actual) if actual == expected))
                }),
                AggregateVariant::Uniform(expected, domain) => (0..arity).all(|index| {
                    arguments
                        .data_type(index)
                        .is_some_and(|actual| matches_carrier(expected, actual))
                        && arguments
                            .value_type(index)
                            .map_or(ValueLogicalType::Physical, |arg| arg.logical_type())
                            == domain
                }),
                AggregateVariant::QDigestBuild(first, _) => {
                    qdigest_arguments_match(first, arity, arguments)
                }
                AggregateVariant::QDigestMerge => {
                    use ValueLogicalType::{QDigestBigint, QDigestDouble, QDigestReal};
                    arguments.value_type(0).is_some_and(|arg| {
                        arg.data_type() == &DataType::Binary
                            && matches!(
                                arg.logical_type(),
                                QDigestBigint | QDigestReal | QDigestDouble
                            )
                    })
                }
                _ => false,
            }
        })
    }
    fn declaration_for_overload(
        &self,
        key: &AggregateOverloadIdentity,
    ) -> Result<&Profile, FunctionResolutionError> {
        self.variants
            .iter()
            .find(|v| v.key.as_str() == key.as_str())
            .ok_or_else(|| {
                FunctionResolutionError::BadSignature(format!(
                    "unknown aggregate overload {}",
                    key.as_str()
                ))
            })
    }
}
// The sort inputs follow the SQL arguments, and can have unrelated carriers.
// An erased signature can validate update channels, but cannot recover a
// digest's parameter from Binary or distinguish a temporal declaration.
fn qdigest_arguments_match(
    first: &DataType,
    arity: usize,
    arguments: crate::aggregate_types::AggregateTypeArguments<'_>,
) -> bool {
    let inputs = [first, &DataType::Int64, &DataType::Float64];
    (1..=3).contains(&arity) && inputs[..arity].iter().enumerate().all(|(index, &ty)|{
        arguments.data_type(index) == Some(ty)
            && arguments.value_type(index).is_none_or(|value| matches!(value.value_type().kind(),novarocks_scalar_types::ValueKind::Scalar(actual) if actual == ty))
    })
}
fn matches_carrier(expected: &DataType, actual: &DataType) -> bool {
    expected == actual || matches!((expected, actual), (DataType::Utf8, DataType::Utf8View))
}

impl AggregateSignatureResolver for AggregateResolver {
    fn resolve_aggregate(
        &self,
        argument_types: &[DataType],
    ) -> Result<ResolvedAggregateSignature, FunctionResolutionError> {
        let declaration = self
            .for_arguments(
                argument_types.len(),
                crate::aggregate_types::AggregateTypeArguments::Arrow(argument_types),
            )
            .ok_or(FunctionResolutionError::NoMatchingSignature {
                candidates: self.variants.len(),
            })?;
        if !(declaration.min_args..=declaration.max_args).contains(&argument_types.len()) {
            return Err(FunctionResolutionError::NoMatchingSignature { candidates: 1 });
        }
        self.resolve_update_signature(
            &AggregateOverloadIdentity::from(&declaration.key),
            argument_types,
        )
    }

    fn supports_ordered_update_channels(&self) -> bool {
        self.variants.iter().any(|profile| profile.ordered)
    }

    fn state_argument_contract(
        &self,
        selected_overload: &AggregateOverloadIdentity,
    ) -> Result<novarocks_scalar_types::AggregateStateArgumentContract, FunctionResolutionError>
    {
        let declaration = self.declaration_for_overload(selected_overload)?;
        Ok(declaration.state_contract)
    }
    fn resolve_update_signature(
        &self,
        selected_overload: &AggregateOverloadIdentity,
        update_argument_types: &[DataType],
    ) -> Result<ResolvedAggregateSignature, FunctionResolutionError> {
        let declaration = self.declaration_for_overload(selected_overload)?;
        let valid = match declaration.variant {
            AggregateVariant::Physical(types) => types == update_argument_types,
            AggregateVariant::Uniform(expected, _) => update_argument_types
                .iter()
                .all(|ty| matches_carrier(expected, ty)),
            AggregateVariant::QDigestBuild(first, _) => qdigest_arguments_match(
                first,
                declaration.min_args,
                crate::aggregate_types::AggregateTypeArguments::Arrow(update_argument_types),
            ),
            AggregateVariant::QDigestMerge => {
                update_argument_types.first() == Some(&DataType::Binary)
            }
            _ => true,
        };
        if !valid {
            return Err(FunctionResolutionError::BadSignature(
                "aggregate input differs from the selected width".into(),
            ));
        }
        let overload = selected_overload.clone();
        if !declaration.ordered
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
            state_format: declaration.state.clone(),
        })
    }
}

struct AggregateDecision<'a> {
    declaration: &'a Profile,
    request: FunctionBindingRequest<'a>,
    output: crate::aggregate_types::AggregateTypeRecipe<'a>,
    intermediate: Option<crate::aggregate_types::AggregateTypeRecipe<'a>>,
}

impl AggregateDecision<'_> {
    fn matches_selected(
        &self,
        selected: &FunctionBindingSelection,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<bool, FunctionBindingError> {
        if selected.argument_types.len() != self.request.arguments.len()
            || selected.overload != self.declaration.key
        {
            return Ok(false);
        }
        for (actual, expected) in selected.argument_types.iter().zip(self.request.arguments) {
            work.step()?;
            if matches!(actual, FunctionArgumentType::Lambda { .. }) {
                if !expected.matches_type_observed(actual, work)? {
                    return Ok(false);
                }
                continue;
            }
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
            self.declaration.nullable,
            self.declaration.output_domain(self.request),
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
        if state.state_argument_contract != self.declaration.state_contract
            || state.state_format != self.declaration.state
        {
            return Ok(false);
        }
        intermediate.matches_value_observed(
            state.intermediate_type.typed_binding().borrowed(),
            self.declaration.state_nullable,
            ValueLogicalType::Physical,
            work,
        )
    }

    fn materialize_pure(
        &self,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<FunctionBindingSelection, FunctionBindingError> {
        work.flush()?;
        let output = self.output.materialize_value_pure(
            self.declaration.nullable,
            self.declaration.output_domain(self.request),
        )?;
        work.step()?;
        let aggregate = if let Some(recipe) = &self.intermediate {
            let intermediate_type = recipe.materialize_value_pure(
                self.declaration.state_nullable,
                ValueLogicalType::Physical,
            )?;
            binding_control::value_type(&intermediate_type, work)?;
            Some(novarocks_functions::AggregateBindingSelection {
                state_argument_contract: self.declaration.state_contract,
                intermediate_type,
                state_format: self.declaration.state.clone(),
            })
        } else {
            None
        };
        binding_control::value_type(&output, work)?;
        Ok(FunctionBindingSelection {
            overload: self.declaration.key.clone(),
            argument_types: binding_control::argument_types(self.request, work)?,
            result_type: FunctionResultType::Scalar(output),
            aggregate,
        })
    }
}

impl AggregateResolver {
    fn value_decision<'a>(
        &'a self,
        request: FunctionBindingRequest<'a>,
        selected: Option<&FunctionOverloadId>,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<AggregateDecision<'a>, FunctionBindingError> {
        request_types_with_constants(request, work)?;
        let arguments = crate::aggregate_types::AggregateTypeArguments::Values(request.arguments);
        let mut declaration = self
            .for_arguments(request.logical_argument_count, arguments)
            .ok_or(FunctionBindingError::NoMatchingOverload)?;
        let name = declaration.name;
        if declaration.semantics == Some(AggregateSemantics::Reduce) {
            if request.logical_argument_count != 4
                || selected.is_some_and(|key| key != &declaration.key)
            {
                return Err(FunctionBindingError::NoMatchingOverload);
            }
            check_reduce_arguments(request.arguments, work)?;
            let output = crate::aggregate_types::AggregateTypeRecipe::Argument(arguments, 1);
            return Ok(AggregateDecision {
                declaration,
                request,
                intermediate: Some(output.clone()),
                output,
            });
        }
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
        if !declaration.ordered
            && !(declaration.min_args..=declaration.max_args).contains(&arguments.len())
        {
            return Err(FunctionBindingError::NoMatchingOverload);
        }
        match declaration.semantics {
            Some(
                meaning @ (AggregateSemantics::Histogram
                | AggregateSemantics::Multimap
                | AggregateSemantics::MapUnion),
            ) => {
                let input = arguments
                    .value_type(0)
                    .ok_or(FunctionBindingError::NoMatchingOverload)?
                    .value_type();
                let key = if meaning == AggregateSemantics::MapUnion {
                    let novarocks_scalar_types::ValueKind::Map { key, .. } = input.kind() else {
                        return Err(FunctionBindingError::NoMatchingOverload);
                    };
                    key
                } else {
                    input
                };
                novarocks_scalar_types::KeyRelation::Identical
                    .validate_collection_key_observed(key, |_| work.step())?
                    .map_err(|_| FunctionBindingError::NoMatchingOverload)?;
            }
            Some(AggregateSemantics::Checksum) => {
                let value = arguments
                    .value_type(0)
                    .ok_or(FunctionBindingError::NoMatchingOverload)?;
                if !novarocks_functions::aggregate_values::ChecksumHash::admits(value, work)? {
                    return Err(FunctionBindingError::NoMatchingOverload);
                }
            }
            Some(
                AggregateSemantics::BitwiseAnd
                | AggregateSemantics::BitwiseOr
                | AggregateSemantics::BitwiseXor,
            ) => {
                let value = arguments
                    .value_type(0)
                    .ok_or(FunctionBindingError::NoMatchingOverload)?;
                if value.logical_type() != ValueLogicalType::Physical
                    || value.data_type() != &DataType::Int64
                {
                    return Err(FunctionBindingError::NoMatchingOverload);
                }
            }
            _ => {}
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
                declaration = self
                    .variants
                    .iter()
                    .find(|v| v.variant == AggregateVariant::VariantKeys)
                    .ok_or(FunctionBindingError::NoMatchingOverload)?;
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
        if matches!(
            declaration.semantics,
            Some(AggregateSemantics::ApproxSet | AggregateSemantics::MergeHyperLogLog)
        ) && arguments
            .value_type(0)
            .and_then(crate::aggregate_public_hll::HllInput::from_value)
            .is_none()
        {
            return Err(FunctionBindingError::NoMatchingOverload);
        }
        if declaration.semantics == Some(AggregateSemantics::MakeSetDigest) {
            let input = arguments
                .value_type(0)
                .ok_or(FunctionBindingError::NoMatchingOverload)?;
            if !crate::aggregate_public_setdigest::supports_make_input(input) {
                return Err(FunctionBindingError::UnavailableImplementation(
                    declaration.key.clone(),
                ));
            }
        }
        // A digest may be selected as a payload, but has no key relation,
        // even when nested inside an otherwise orderable row or array.
        let key_index = match name {
            "min" | "max" | "map_agg" => Some(0),
            "min_by" | "max_by" => Some(1),
            _ => None,
        };
        if let Some(key) = key_index.and_then(|i| arguments.value_type(i))
            && (key.value_type().non_comparable_leaf().is_some()
                || (name != "map_agg" && contains_color(key.value_type(), work)?))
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
            && overload != &declaration.key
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
        Ok(AggregateDecision {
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

impl novarocks_functions::BorrowedBindingResolver for AggregateResolver {}

impl FunctionBindingResolver for AggregateResolver {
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

// COLOR is an equality key, but cannot supply an ordering for extrema.
// Inspect only this domain so existing aggregate state bindings for other
// types retain their own eligibility rules.
fn contains_color(
    ty: &novarocks_scalar_types::ValueTypeRef,
    work: &mut CompileCheckpoints<'_>,
) -> Result<bool, FunctionBindingError> {
    work.step()?;
    if ty.domain() == Some(ValueLogicalType::Color) {
        return Ok(true);
    }
    for index in 0..ty.child_count() {
        if let Some(child) = ty.child_type_at(index)
            && contains_color(child, work)?
        {
            return Ok(true);
        }
    }
    Ok(false)
}

fn check_reduce_arguments(
    args: &[FunctionArgument],
    work: &mut CompileCheckpoints<'_>,
) -> Result<(), FunctionBindingError> {
    use novarocks_functions::aggregate_callback::ReduceState;
    let [
        FunctionArgument::Value {
            value_type: input, ..
        },
        FunctionArgument::Value {
            value_type: state, ..
        },
        update @ FunctionArgument::Lambda { .. },
        combine @ FunctionArgument::Lambda { .. },
    ] = args
    else {
        return Err(FunctionBindingError::NoMatchingOverload);
    };
    let carrier = ReduceState::for_type(state).ok_or(FunctionBindingError::NoMatchingOverload)?;
    for (body, rhs) in [(update, input), (combine, state)] {
        let FunctionArgument::Lambda {
            parameter_types,
            result_type,
        } = body
        else {
            unreachable!()
        };
        let [left, right] = &parameter_types[..] else {
            return Err(FunctionBindingError::NoMatchingOverload);
        };
        if left.nullable() != (carrier == ReduceState::Slice)
            || right.nullable()
            || !left
                .same_physical_binding_ignoring_root_nullability_observed(state, || work.step())?
            || !right
                .same_physical_binding_ignoring_root_nullability_observed(rhs, || work.step())?
            || !result_type
                .same_physical_binding_ignoring_root_nullability_observed(state, || work.step())?
        {
            return Err(FunctionBindingError::NoMatchingOverload);
        }
    }
    Ok(())
}
