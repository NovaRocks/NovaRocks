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

//! Fixed signatures shared by control, invocation, window and metadata authors.
use super::{Implementation, ProtocolOverload, register_overloads};
use crate::{
    EngineFunctionCatalogBuilder, FunctionArgument, FunctionArgumentType,
    FunctionBindingDeclaration, FunctionBindingError, FunctionBindingRequest,
    FunctionBindingResolver, FunctionBindingResolverOwner, FunctionBindingSelection,
    FunctionCatalogError, FunctionDefinition, FunctionKind, FunctionOverloadId, FunctionResultType,
    FunctionValueType, FunctionVisibility, binding_control,
    overload_selection::{self, OverloadCandidate, binding_resolution_error},
    signature::Signature,
};
use arrow_schema::DataType;
use novarocks_scalar_types::{
    CompileCheckpoints, FunctionNullBehavior, PureCompileControl, ValueLogicalType,
};
use std::sync::Arc;

#[derive(Clone, Copy, Default)]
pub enum Nullability {
    #[default]
    Nullable,
    NonNull,
    First,
    All,
    Branches,
    Any,
}

pub type CheckInputs = fn(
    &[FunctionArgument],
    &[FunctionValueType],
    &mut CompileCheckpoints<'_>,
) -> Result<(), FunctionBindingError>;

pub type WindowArguments = fn(
    &[FunctionArgument],
    &mut CompileCheckpoints<'_>,
) -> Result<Option<Vec<FunctionArgument>>, FunctionBindingError>;

#[derive(Default)]
pub struct FixedRules {
    /// Initial syntax binding only. Frozen calls already carry converted arguments.
    pub window_arguments: Option<WindowArguments>,
    pub nullable: Nullability,
    pub domain: Option<ValueLogicalType>,
    pub physical: Option<DataType>,
    pub check: Option<CheckInputs>,
    /// A selected control may need the original CHAR declaration to perform
    /// its own demand-time conversion instead of a VARCHAR retag.
    pub preserve_char_argument: Option<usize>,
}

pub struct FixedResolver {
    kind: FunctionKind,
    pub(crate) rules: FixedRules,
    behavior: Option<FunctionNullBehavior>,
    signatures: Vec<(FunctionOverloadId, Signature, String)>,
}

pub struct FixedRegistration {
    pub declaration: FunctionBindingDeclaration,
    pub resolver: FixedResolver,
    pub implementations: Vec<crate::PureImplementationDeclaration>,
}

pub fn fixed_registration(
    name: &str,
    kind: FunctionKind,
    visibility: FunctionVisibility,
    signatures: impl IntoIterator<Item = Signature>,
    rules: FixedRules,
    implementation: Implementation,
) -> Result<FixedRegistration, FunctionCatalogError> {
    let behavior = match &implementation {
        Implementation::Installed { effects, .. } | Implementation::MetadataOnly(effects) => {
            Some(effects.null_behavior.clone())
        }
        Implementation::SemanticsOnly(_) => None,
        Implementation::DeclaredOnly(_) => {
            return Err(super::registration::catalogue_error(
                "no executable overload for fixed registration",
                name,
            ));
        }
    };
    let entries = signatures.into_iter().map(|typed| {
        let signature = typed.canonical();
        let result_pattern = match rules.domain {
            Some(domain) => format!(
                "{signature};root={}",
                domain.metadata_value().expect("declared semantic root")
            ),
            None => signature.clone(),
        };
        ProtocolOverload {
            display: typed
                .public_forms
                .clone()
                .unwrap_or_else(|| vec![typed.public_signature(rules.domain)]),
            signature: signature.clone().into(),
            result_pattern: result_pattern.into(),
            variant: (typed, signature),
            aggregate: None,
            implementation: implementation.clone(),
        }
    });
    let registered = register_overloads(name, kind, visibility, entries, None)?;
    let signatures = registered
        .variants
        .into_iter()
        .map(|(id, (signature, canonical))| (id, signature, canonical))
        .collect();
    Ok(FixedRegistration {
        declaration: registered.declaration,
        implementations: registered.implementations,
        resolver: FixedResolver {
            kind,
            rules,
            behavior,
            signatures,
        },
    })
}

pub fn register_metadata(
    builder: &mut EngineFunctionCatalogBuilder,
    name: &str,
    signatures: impl IntoIterator<Item = Signature>,
    rules: FixedRules,
    row_error: crate::FunctionIntrinsicRowError,
) -> Result<(), FunctionCatalogError> {
    let registered = fixed_registration(
        name,
        FunctionKind::Scalar,
        FunctionVisibility::Public,
        signatures,
        rules,
        Implementation::SemanticsOnly(crate::FunctionSemantics {
            volatility: crate::FunctionVolatility::Immutable,
            argument_evaluation: crate::FunctionArgumentEvaluation::Eager,
            failure_behavior: crate::FunctionFailureBehavior::Propagate,
            intrinsic_row_error: row_error,
        }),
    )?;
    builder.register(FunctionDefinition::bound_with_owner(
        name,
        FunctionVisibility::Public,
        registered.declaration,
        FunctionBindingResolverOwner::fixed_scalar(Arc::new(registered.resolver)),
        None,
    )?)
}
pub fn request_types_with_constants(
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

pub use crate::authoring::relation::constant_source;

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

fn scalar_result_nullable(
    policy: Nullability,
    request: FunctionBindingRequest<'_>,
    work: &mut CompileCheckpoints<'_>,
) -> Result<bool, FunctionBindingError> {
    let value_nullable = |index: usize| match request.arguments.get(index) {
        Some(FunctionArgument::Value { value_type, .. }) => value_type.nullable(),
        Some(FunctionArgument::Lambda { result_type, .. }) => result_type.nullable(),
        Some(FunctionArgument::CandidateGroup { .. }) | None => false,
    };
    let first_value = match request.arguments.first() {
        Some(FunctionArgument::Value { value_type, .. }) => Some(value_type),
        _ => None,
    };
    let indices = 0..request.logical_argument_count;
    Ok(match policy {
        Nullability::Nullable => true,
        Nullability::NonNull => false,
        Nullability::First => first_value.is_some_and(FunctionValueType::nullable),
        Nullability::All => nullable_arguments(indices, true, &value_nullable, work)?,
        Nullability::Branches => nullable_arguments(indices.skip(1), false, &value_nullable, work)?,
        Nullability::Any => nullable_arguments(indices, false, &value_nullable, work)?,
    })
}
struct FixedScalarResultDecision {
    exact_physical: Option<DataType>,
    domain: Option<ValueLogicalType>,
    nullable: bool,
}
impl FixedScalarResultDecision {
    fn materialize(
        &self,
        result: FunctionValueType,
    ) -> Result<FunctionValueType, FunctionBindingError> {
        self.materialize_with_construction(
            result,
            &mut crate::scalar_construction::ScalarConstruction::<std::convert::Infallible>::new(
                novarocks_scalar_types::ValueTypeStorageLifetime::pure(),
                None,
            ),
        )
        .map_err(|error| {
            FunctionBindingError::InvalidBinding(
                crate::scalar_construction::pure_string(error).into(),
            )
        })
    }
    fn materialize_with_construction<E>(
        &self,
        mut result: FunctionValueType,
        creation: &mut crate::scalar_construction::ScalarConstruction<'_, E>,
    ) -> Result<FunctionValueType, crate::scalar_construction::Failure<E>> {
        if let Some(carrier) = &self.exact_physical {
            return creation.value(carrier.clone(), self.nullable, ValueLogicalType::Physical);
        }
        if let Some(domain) = self.domain {
            result = creation.value(result.data_type().clone(), true, domain)?;
        }
        creation.nullable(&result, self.nullable)
    }
    fn matches(
        &self,
        original: crate::scalar_type_recipe::ScalarTypeRecipe<'_>,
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

impl FixedResolver {
    fn overload_index_observed(
        &self,
        overload: &FunctionOverloadId,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<usize, FunctionBindingError> {
        let mut index = None;
        for (ordinal, candidate) in self.signatures.iter().enumerate() {
            work.step()?;
            if &candidate.0 == overload {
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
        let resolved = overload_selection::resolve_scalar_value_signature_view_at_overload(
            || Ok(&self.signatures[index].1),
            argument_types,
            work.control(),
        )
        .map_err(binding_resolution_error)?;
        self.selection(index, resolved, request, work)
    }

    fn apply_argument_rules(
        &self,
        argument_types: &mut [FunctionValueType],
        request: FunctionBindingRequest<'_>,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<(), FunctionBindingError> {
        for _value in argument_types.iter() {
            work.step()?;
        }
        if let Some(index) = self.rules.preserve_char_argument
            && let Some(FunctionArgument::Value { value_type, .. }) = request.arguments.get(index)
            && crate::character_value::fixed_char_width(value_type).is_some()
        {
            let target = argument_types
                .get_mut(index)
                .ok_or(FunctionBindingError::NoMatchingOverload)?;
            *target = value_type.clone();
        }
        if let Some(check) = self.rules.check {
            check(request.arguments, argument_types, work)?;
        }
        Ok(())
    }
    fn result_decision(
        &self,
        request: FunctionBindingRequest<'_>,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<FixedScalarResultDecision, FunctionBindingError> {
        let exact_physical = self.rules.physical.clone();
        Ok(FixedScalarResultDecision {
            exact_physical,
            domain: self.rules.domain,
            nullable: scalar_result_nullable(self.rules.nullable, request, work)?,
        })
    }
    fn selection(
        &self,
        index: usize,
        mut resolved: crate::overload_selection::ResolvedScalarValueSignature,
        request: FunctionBindingRequest<'_>,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<FunctionBindingSelection, FunctionBindingError> {
        self.apply_argument_rules(&mut resolved.argument_types, request, work)?;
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
            overload: self.signatures[index].0.clone(),
            argument_types: novarocks_scalar_types::FunctionArgumentTypes::from_pure_boxed(
                argument_types.into_boxed_slice(),
            ),
            result_type: FunctionResultType::Scalar(resolved.return_type),
            aggregate: None,
        })
    }
}

impl FunctionBindingResolver for FixedResolver {
    fn resolve(
        &self,
        request: FunctionBindingRequest<'_>,
        control: &dyn PureCompileControl,
    ) -> Result<FunctionBindingSelection, FunctionBindingError> {
        binding_control::scope(control, |work| {
            request_types_with_constants(request, work)?;
            let argument_types = binding_control::scalar_types(request, work)?;
            work.flush()?;
            let (index, resolved) =
                overload_selection::value_resolution_scope(work.control(), |work| {
                    let mut candidates = Vec::with_capacity(self.signatures.len());
                    for (index, (_, signature, canonical)) in self.signatures.iter().enumerate() {
                        let returns_null_on_unknown = match &self.behavior {
                            Some(behavior) => overload_selection::returns_null_on_unknown(
                                self.kind,
                                behavior,
                                argument_types,
                                work,
                            )?,
                            None => false,
                        };
                        candidates.push(OverloadCandidate {
                            index,
                            signature,
                            canonical,
                            returns_null_on_unknown,
                            result_type: None,
                        });
                    }
                    overload_selection::select_overload_observed(&candidates, argument_types, work)
                })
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
impl FixedResolver {
    pub(crate) fn validate_selected_with_creator_in<H>(
        &self,
        selected: &FunctionBindingSelection,
        request: FunctionBindingRequest<'_>,
        creation: &mut dyn novarocks_scalar_types::ValueSchemaCreationScope<H>,
        control: &dyn PureCompileControl,
    ) -> Result<(), crate::FunctionBindingCreationFailure<H>> {
        self.validate_selected_with_creation(selected, request, Some(creation), control)
    }
    fn validate_selected_with_creation<H>(
        &self,
        selected: &FunctionBindingSelection,
        request: FunctionBindingRequest<'_>,
        mut creation: Option<&mut dyn novarocks_scalar_types::ValueSchemaCreationScope<H>>,
        control: &dyn PureCompileControl,
    ) -> Result<(), crate::FunctionBindingCreationFailure<H>> {
        binding_control::created_scope(control, |work| {
            request_types_with_constants(request, work)?;
            let index = self.overload_index_observed(&selected.overload, work)?;
            let argument_types = binding_control::scalar_types(request, work)?;
            work.flush()?;
            let mut decision = match crate::scalar_construction::borrow_creator(&mut creation) {
                Some(creation) => {
                    overload_selection::scalar_value_decision_at_overload_with_creator_in(
                        || Ok(&self.signatures[index].1),
                        argument_types,
                        creation,
                        work.control(),
                    )
                    .map_err(crate::scalar_construction::into_binding_creation)?
                }
                None => overload_selection::scalar_value_decision_at_overload(
                    || Ok(&self.signatures[index].1),
                    argument_types,
                    work.control(),
                )
                .map_err(binding_resolution_error)?,
            };
            self.apply_argument_rules(&mut decision.argument_types, request, work)?;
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
                    crate::scalar_construction::with_resolution_creation(
                        crate::scalar_construction::borrow_creator(&mut creation),
                        work,
                        |creation| result.materialize_with_construction(expected, creation),
                    )
                    .map_err(crate::scalar_construction::into_binding_creation)?,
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
