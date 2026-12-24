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

//! Merge ordered builtin parts and install their exact scalar authors.

use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;

use novarocks_scalar_types::{
    CallEffectContext, CallProofScope, CompilePhase, FunctionArgumentTypes, SemanticParameterRef,
    SemanticParameters, ValueSchemaCreationScope,
};

use super::collection_lambda::{CollectionLambdaSignature, PrepareCollectionLambda};
use super::{
    CallEffects, CompileCheckpoints, FunctionEffectDeclaration, PureCompileControl,
    ScalarFunctionFacts, ScalarImplementation, ScalarOverload, ScalarPartialDefinition,
    ScalarPattern,
};
use crate::binding_control::{self, ScalarTypes};
use crate::kernel_control::{compile_failure, invalid};
use crate::overload_selection::{
    OverloadCandidate, ResolvedScalarValueSignature, authored_decision_at_overload,
    returns_null_on_unknown, select_authored_overload_observed,
};
use crate::{
    CallEffectInput, CheckedCallEffectInput, CheckedOwnerFailure, CheckedPureRoute,
    FunctionArgument, FunctionArgumentType, FunctionBindingCreationFailure,
    FunctionBindingDeclaration, FunctionBindingError, FunctionBindingRequest,
    FunctionBindingResolver, FunctionBindingResolverOwner, FunctionBindingSelection,
    FunctionCatalogError, FunctionDefinition, FunctionEffectOwner, FunctionEffectOwnerError,
    FunctionId, FunctionIntrinsicRowError, FunctionKind, FunctionOverloadDeclaration,
    FunctionOverloadId, FunctionResultType, FunctionVisibility, KernelFailure,
    PreparedScalarKernel, PureFunctionMetadataOwner, PureImplementationDeclaration, PureKernelAbi,
    ScalarCallContract, ScalarRegistration,
};
use crate::{
    CheckedHigherOrderPreparation, HigherOrderBindingShape, HigherOrderCallContract,
    LambdaBodyContracts, PreparedHigherOrderKernel, PureHigherOrderImplementation,
};

#[derive(Default)]
pub(crate) struct PartialScalarRegistry {
    parts: BTreeMap<&'static str, MergedPart>,
}

struct LambdaContribution {
    signature: CollectionLambdaSignature,
    prepare: Option<PrepareCollectionLambda>,
}

struct MergedPart {
    lambda: Option<LambdaContribution>,
    facts: ScalarFunctionFacts,
    first_bundle: &'static str,
    signatures: BTreeMap<Box<str>, &'static str>,
    overloads: Vec<PendingOverload>,
}

struct PendingOverload {
    canonical: Box<str>,
    description: &'static str,
    definition: ScalarOverload<ScalarPattern>,
}

impl PartialScalarRegistry {
    pub(crate) fn register<S: Into<ScalarPattern>>(
        &mut self,
        bundle: &'static str,
        part: ScalarPartialDefinition<S>,
    ) -> Result<(), FunctionCatalogError> {
        let name = part.facts.name;
        crate::validate_canonical_name(name)?;
        if part.overloads.is_empty() {
            return Err(FunctionCatalogError::EmptySignatureSet { name: name.into() });
        }

        let existing = self.parts.get(name);
        if let Some(existing) = existing
            && existing.facts.visibility != part.facts.visibility
        {
            return Err(FunctionCatalogError::ConflictingScalarPart {
                name: name.into(),
                first_bundle: existing.first_bundle,
                second_bundle: bundle,
            });
        }

        if existing.is_some_and(|part| {
            part.overloads
                .iter()
                .any(|o| matches!(o.definition.signature, ScalarPattern::Relation(_)))
        }) {
            return Err(catalogue_error(
                "structural scalar cannot compete with other signatures",
                name,
            ));
        }
        let mut signatures = BTreeMap::new();
        let count = part.overloads.len();
        let mut overloads = Vec::with_capacity(count);
        for definition in part.overloads {
            let definition = definition.into_pattern();
            if matches!(definition.implementation, ScalarImplementation::Row(_))
                && (!definition.dependencies.is_empty() || definition.may_raise_invocation_data)
            {
                return Err(catalogue_error(
                    "row implementation cannot require batch capabilities",
                    name,
                ));
            }
            let canonical: Box<str> = match &definition.signature {
                ScalarPattern::Relation(relation) => {
                    if definition.result_type.is_some() || count != 1 || existing.is_some() {
                        return Err(catalogue_error(
                            "structural scalar requires a single relation",
                            name,
                        ));
                    }
                    relation.canonical().into()
                }
                ScalarPattern::Ordinary(signature) => {
                    signature
                        .validate_authored(definition.result_type.is_some())
                        .map_err(|error| catalogue_error("authored scalar signature", error))?;
                    signature.canonical().into()
                }
                ScalarPattern::Exact(pattern) => {
                    if part.facts.visibility != FunctionVisibility::Hidden
                        || name != pattern.name()
                        || definition.result_type.is_some()
                        || definition.effects.environment_dependencies.as_ref()
                            != pattern.dependencies()
                    {
                        return Err(catalogue_error("exact scalar declaration", name));
                    }
                    pattern.canonical().into()
                }
            };
            let first_bundle = existing
                .and_then(|existing| existing.signatures.get(canonical.as_ref()).copied())
                .or_else(|| signatures.insert(canonical.clone(), bundle));
            if let Some(first_bundle) = first_bundle {
                return Err(FunctionCatalogError::DuplicateScalarPartSignature {
                    name: name.into(),
                    signature: canonical,
                    first_bundle,
                    second_bundle: bundle,
                });
            }
            overloads.push(PendingOverload {
                canonical,
                description: part.facts.description,
                definition,
            });
        }
        let merged = self.parts.entry(name).or_insert_with(|| MergedPart {
            lambda: None,
            facts: part.facts,
            first_bundle: bundle,
            signatures: BTreeMap::new(),
            overloads: Vec::new(),
        });
        merged.signatures.append(&mut signatures);
        merged.overloads.extend(overloads);
        Ok(())
    }

    pub(crate) fn register_lambda(
        &mut self,
        bundle: &'static str,
        signature: CollectionLambdaSignature,
        prepare: Option<PrepareCollectionLambda>,
    ) -> Result<(), FunctionCatalogError> {
        let name = signature.name();
        let merged = self.parts.entry(name).or_insert_with(|| MergedPart {
            facts: ScalarFunctionFacts {
                name,
                visibility: FunctionVisibility::Public,
                description: "",
            },
            first_bundle: bundle,
            signatures: BTreeMap::new(),
            overloads: Vec::new(),
            lambda: None,
        });
        if merged.facts.visibility != FunctionVisibility::Public {
            return Err(FunctionCatalogError::ConflictingScalarPart {
                name: name.into(),
                first_bundle: merged.first_bundle,
                second_bundle: bundle,
            });
        }
        let key: Box<str> = signature.overload().as_str().into();
        if let Some(&first_bundle) = merged.signatures.get(&key) {
            return Err(FunctionCatalogError::DuplicateScalarPartSignature {
                name: name.into(),
                signature: key,
                first_bundle,
                second_bundle: bundle,
            });
        }
        merged.signatures.insert(key, bundle);
        merged.lambda = Some(LambdaContribution { signature, prepare });
        Ok(())
    }

    pub(crate) fn into_definitions(self) -> Result<Vec<FunctionDefinition>, FunctionCatalogError> {
        self.parts
            .into_values()
            .map(MergedPart::into_definition)
            .collect()
    }
}

impl MergedPart {
    fn into_definition(self) -> Result<FunctionDefinition, FunctionCatalogError> {
        let name = self.facts.name;
        let visibility = self.facts.visibility;
        let author = Arc::new(self.into_author()?);
        if author.lambda.is_some() {
            FunctionDefinition::registered_scalar_higher_order(name, visibility, author)
        } else {
            FunctionDefinition::registered_scalar(name, visibility, author)
        }
        .map_err(|error| catalogue_error("authored scalar implementation", error))
    }

    fn into_author(self) -> Result<AuthoredScalar, FunctionCatalogError> {
        let ScalarFunctionFacts {
            name, visibility, ..
        } = self.facts;
        let function = function_identity(name)?;
        let mut declarations = Vec::with_capacity(self.overloads.len());
        let mut implementations = Vec::with_capacity(self.overloads.len());
        let mut overloads = Vec::with_capacity(self.overloads.len());
        let mut display = Vec::new();
        for PendingOverload {
            canonical,
            description,
            definition,
        } in self.overloads
        {
            let identity = overload_identity(name, &canonical)?;
            let forms = if visibility == FunctionVisibility::Hidden {
                Vec::new()
            } else {
                match &definition.signature {
                    ScalarPattern::Ordinary(declared) => {
                        declared.public_forms.clone().unwrap_or_else(|| {
                            let mut form = declared.public_signature(None);
                            form.description = description.into();
                            vec![form]
                        })
                    }
                    ScalarPattern::Relation(super::ValueRelation::MapEntries) => {
                        vec![crate::FunctionPublicSignature::new(
                            "map(K,V)",
                            "array(row(K,V))",
                            description,
                        )]
                    }
                    _ => return Err(catalogue_error("public exact scalar", name)),
                }
            };
            display.push((identity.clone(), forms));
            declarations.push(FunctionOverloadDeclaration::from_effects(
                identity.clone(),
                canonical.clone(),
                canonical.clone(),
                None,
                definition.effects.clone(),
            ));
            implementations.push(PureImplementationDeclaration {
                overload: identity.clone(),
                implementation: definition.implementation_id.clone(),
                abi: PureKernelAbi::ScalarV1,
            });
            overloads.push(AuthoredOverload {
                identity,
                canonical,
                definition,
            });
        }
        if let Some(lambda) = &self.lambda {
            let signature = &lambda.signature;
            declarations.push(signature.declaration());
            implementations.push(signature.implementation()?);
            display.push((signature.overload(), vec![signature.public_signature()]));
        }
        let declaration = FunctionBindingDeclaration::try_new_complete(
            function,
            FunctionKind::Scalar,
            declarations,
        )
        .and_then(|declaration| declaration.with_public_signatures(display))
        .map_err(|error| catalogue_error("authored scalar declaration", error))?;
        Ok(AuthoredScalar {
            lambda: self.lambda,
            declaration,
            overloads: overloads.into_boxed_slice(),
            implementations: implementations.into_boxed_slice(),
            #[cfg(any(test, novarocks_dev_controls))]
            refuse_preparation: false,
        })
    }
}

pub(super) fn function_identity(name: &str) -> Result<FunctionId, FunctionCatalogError> {
    FunctionId::try_new(format!("builtin.scalar/{name}/v1"))
        .map_err(|error| catalogue_error("authored scalar function", error))
}

pub(super) fn overload_identity(
    name: &str,
    canonical: &str,
) -> Result<FunctionOverloadId, FunctionCatalogError> {
    super::scalar_overload_id(name, canonical)
        .map_err(|error| catalogue_error("authored scalar overload", error))
}

pub(super) fn catalogue_error(
    subject: &'static str,
    error: impl fmt::Display,
) -> FunctionCatalogError {
    FunctionCatalogError::InvalidStableIdentity {
        subject,
        value: error.to_string().into(),
    }
}

struct AuthoredOverload {
    identity: FunctionOverloadId,
    canonical: Box<str>,
    definition: ScalarOverload<ScalarPattern>,
}

// Design: ADR-0333 (docs/adr/ADR-0333-bind-nested-operations-and-call-protocols-per-overload.md)
pub(crate) struct AuthoredScalar {
    lambda: Option<LambdaContribution>,
    #[cfg(any(test, novarocks_dev_controls))]
    refuse_preparation: bool,
    declaration: FunctionBindingDeclaration,
    // The public binding declaration sorts its members by identity. Selection
    // retains the original contributor and author order here.
    overloads: Box<[AuthoredOverload]>,
    implementations: Box<[PureImplementationDeclaration]>,
}

impl AuthoredScalar {
    pub(crate) fn has_dependencies(&self, key: &FunctionOverloadId) -> bool {
        self.overloads
            .iter()
            .any(|o| &o.identity == key && !o.definition.dependencies.is_empty())
    }

    #[cfg(any(test, novarocks_dev_controls))]
    pub(crate) fn fixture(
        part: ScalarPartialDefinition,
        refuse_preparation: bool,
    ) -> FunctionDefinition {
        let name = part.facts.name;
        let visibility = part.facts.visibility;
        let mut registry = PartialScalarRegistry::default();
        registry.register("fixture", part).unwrap();
        let mut owner = registry.parts.remove(name).unwrap().into_author().unwrap();
        owner.refuse_preparation = refuse_preparation;
        FunctionDefinition::registered_scalar(name, visibility, Arc::new(owner)).unwrap()
    }

    #[cfg(any(test, novarocks_dev_controls))]
    fn check_fixture_support(
        &self,
        selected: &FunctionBindingSelection,
    ) -> Result<(), FunctionBindingError> {
        if self.refuse_preparation {
            return Err(FunctionBindingError::UnavailableImplementation(
                selected.overload.clone(),
            ));
        }
        Ok(())
    }

    fn overload(
        &self,
        identity: &FunctionOverloadId,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<&AuthoredOverload, FunctionBindingError> {
        for overload in &self.overloads {
            work.step()?;
            if &overload.identity == identity {
                return Ok(overload);
            }
        }
        Err(FunctionBindingError::UnknownOverload(identity.clone()))
    }

    fn selection(
        overload: &AuthoredOverload,
        resolved: ResolvedScalarValueSignature,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<FunctionBindingSelection, FunctionBindingError> {
        let ScalarPattern::Ordinary(signature) = &overload.definition.signature else {
            return Err(invalid_selection());
        };
        signature.require_operations(
            &overload.identity,
            &resolved.argument_types,
            &resolved.return_type,
            work,
        )?;
        let mut argument_types = Vec::with_capacity(resolved.argument_types.len());
        for value in resolved.argument_types {
            work.step()?;
            argument_types.push(FunctionArgumentType::Value(value));
        }
        Ok(FunctionBindingSelection {
            overload: overload.identity.clone(),
            argument_types: FunctionArgumentTypes::from_pure_boxed(
                argument_types.into_boxed_slice(),
            ),
            result_type: FunctionResultType::Scalar(resolved.return_type),
            aggregate: None,
        })
    }

    fn lambda_at(&self, overload: &FunctionOverloadId) -> Option<&LambdaContribution> {
        self.lambda
            .as_ref()
            .filter(|part| part.signature.owns_overload(overload))
    }

    fn validate_selected_in<H>(
        &self,
        selected: &FunctionBindingSelection,
        request: FunctionBindingRequest<'_>,
        mut creation: Option<&mut dyn ValueSchemaCreationScope<H>>,
        control: &dyn PureCompileControl,
    ) -> Result<(), FunctionBindingCreationFailure<H>> {
        if let Some(part) = self.lambda_at(&selected.overload) {
            return part
                .signature
                .validate_selected(selected, request, control)
                .map_err(Into::into);
        }
        created_binding_scope(control, |work| {
            let overload = self.overload(&selected.overload, work)?;
            let arguments = request_arguments(request, work)?;
            work.flush()?;
            let declared = match &overload.definition.signature {
                ScalarPattern::Ordinary(signature) => signature,
                ScalarPattern::Relation(relation) => {
                    let values = arguments.iter().cloned().collect::<Vec<_>>();
                    let result = relation.result(
                        &values,
                        arguments.expected(),
                        Some(request),
                        work,
                        creation,
                    )?;
                    let FunctionResultType::Scalar(actual) = &selected.result_type else {
                        return Err(invalid_selection().into());
                    };
                    if selected.aggregate.is_some()
                        || values.len() != selected.argument_types.len()
                        || !binding_control::exact_type(actual, &result, work)?
                    {
                        return Err(invalid_selection().into());
                    }
                    for (ty, arg) in values.iter().zip(&selected.argument_types) {
                        work.step()?;
                        let FunctionArgumentType::Value(formal) = arg else {
                            return Err(invalid_selection().into());
                        };
                        if !binding_control::exact_type(ty, formal, work)? {
                            return Err(invalid_selection().into());
                        }
                    }
                    return Ok(());
                }
                ScalarPattern::Exact(pattern) => {
                    // The exact relation borrows the original ports. It creates
                    // no replacement type or list of expected arguments.
                    let target = arguments.expected().ok_or_else(invalid_selection)?;
                    let FunctionResultType::Scalar(actual) = &selected.result_type else {
                        return Err(invalid_selection().into());
                    };
                    if selected.aggregate.is_some()
                        || arguments.len() != selected.argument_types.len()
                        || !pattern.accepts(arguments, target, work)?
                        || !binding_control::exact_type(actual, target, work)?
                    {
                        return Err(invalid_selection().into());
                    }
                    for (original, frozen) in arguments.iter().zip(&selected.argument_types) {
                        work.step()?;
                        let FunctionArgumentType::Value(ty) = frozen else {
                            return Err(invalid_selection().into());
                        };
                        if !binding_control::exact_type(original, ty, work)? {
                            return Err(invalid_selection().into());
                        }
                    }
                    return Ok(());
                }
            };
            let mut decision = authored_decision_at_overload(
                declared,
                &overload.identity,
                arguments,
                crate::scalar_construction::borrow_creator(&mut creation),
                work,
            )?;
            decision.finish_authored_in(
                arguments,
                overload.definition.result_type,
                crate::scalar_construction::borrow_creator(&mut creation),
                work,
            )?;
            let resolved = decision.into_signature();
            if selected.aggregate.is_some()
                || selected.argument_types.len() != resolved.argument_types.len()
            {
                return Err(invalid_selection().into());
            }
            for (expected, actual) in resolved.argument_types.iter().zip(&selected.argument_types) {
                work.step()?;
                let FunctionArgumentType::Value(actual) = actual else {
                    return Err(invalid_selection().into());
                };
                if !binding_control::exact_type(expected, actual, work)? {
                    return Err(invalid_selection().into());
                }
            }
            let FunctionResultType::Scalar(actual) = &selected.result_type else {
                return Err(invalid_selection().into());
            };
            if !binding_control::exact_type(&resolved.return_type, actual, work)? {
                return Err(invalid_selection().into());
            }
            declared.require_operations_in(
                &overload.identity,
                &resolved.argument_types,
                &resolved.return_type,
                creation,
                work,
            )?;
            Ok(())
        })
    }

    pub(crate) fn validate_selected_with_creator_in<H>(
        &self,
        selected: &FunctionBindingSelection,
        request: FunctionBindingRequest<'_>,
        creation: &mut dyn ValueSchemaCreationScope<H>,
        control: &dyn PureCompileControl,
    ) -> Result<(), FunctionBindingCreationFailure<H>> {
        self.validate_selected_in(selected, request, Some(creation), control)
    }
}

fn binding_scope<T>(
    control: &dyn PureCompileControl,
    body: impl FnOnce(&mut CompileCheckpoints<'_>) -> Result<T, FunctionBindingError>,
) -> Result<T, FunctionBindingError> {
    let mut work = CompileCheckpoints::try_new(control, CompilePhase::FunctionSpecialization)?;
    let result = body(&mut work);
    work.finish_result(result, FunctionBindingError::from)
}

fn created_binding_scope<T, H>(
    control: &dyn PureCompileControl,
    body: impl FnOnce(&mut CompileCheckpoints<'_>) -> Result<T, FunctionBindingCreationFailure<H>>,
) -> Result<T, FunctionBindingCreationFailure<H>> {
    let mut work = CompileCheckpoints::try_new(control, CompilePhase::FunctionSpecialization)?;
    let result = body(&mut work);
    work.finish_result(result, FunctionBindingCreationFailure::from)
}

fn invalid_selection() -> FunctionBindingError {
    FunctionBindingError::InvalidBinding(
        "selected scalar types differ from the authored overload".into(),
    )
}

pub(super) fn request_arguments<'a>(
    request: FunctionBindingRequest<'a>,
    work: &mut CompileCheckpoints<'_>,
) -> Result<ScalarTypes<'a>, FunctionBindingError> {
    if request.logical_argument_count != request.arguments.len() {
        return Err(FunctionBindingError::NoMatchingOverload);
    }
    binding_control::request_types(request, work)?;
    for argument in request.arguments {
        work.step()?;
        if let FunctionArgument::Value {
            value_type,
            constant: Some(constant),
        } = argument
            && !binding_control::exact_type(value_type, constant.value_type(), work)?
        {
            return Err(FunctionBindingError::InvalidBinding(
                "constant source type differs from its argument type".into(),
            ));
        }
    }
    binding_control::scalar_types(request, work)
}

/// Register a real signature that is recognized during selection but has no kernel.
pub fn unavailable_scalar(
    name: &str,
    signature: super::Signature,
    effects: FunctionEffectDeclaration,
) -> Result<FunctionDefinition, FunctionCatalogError> {
    let canonical = signature.canonical();
    let null_behavior = effects.null_behavior.clone();
    let registered = super::register_overloads(
        name,
        FunctionKind::Scalar,
        FunctionVisibility::Public,
        [super::ProtocolOverload {
            variant: (),
            signature: canonical.clone().into(),
            result_pattern: canonical.clone().into(),
            display: Vec::new(),
            implementation: super::Implementation::MetadataOnly(effects),
            aggregate: None,
        }],
        None,
    )?;
    FunctionDefinition::try_new_bound(
        name,
        FunctionVisibility::Public,
        registered.declaration,
        Arc::new(UnavailableScalar {
            identity: registered.variants[0].0.clone(),
            signature,
            canonical,
            null_behavior,
        }),
    )
}

struct UnavailableScalar {
    identity: FunctionOverloadId,
    signature: super::Signature,
    canonical: String,
    null_behavior: super::FunctionNullBehavior,
}

impl FunctionBindingResolver for UnavailableScalar {
    fn resolve(
        &self,
        request: FunctionBindingRequest<'_>,
        control: &dyn PureCompileControl,
    ) -> Result<FunctionBindingSelection, FunctionBindingError> {
        binding_scope(control, |work| {
            let arguments = request_arguments(request, work)?;
            let candidate = OverloadCandidate {
                index: 0,
                signature: &self.signature,
                canonical: &self.canonical,
                returns_null_on_unknown: returns_null_on_unknown(
                    FunctionKind::Scalar,
                    &self.null_behavior,
                    arguments,
                    work,
                )?,
                result_type: None,
            };
            select_authored_overload_observed(|_| &self.identity, &[candidate], arguments, work)?;
            Err(FunctionBindingError::UnavailableImplementation(
                self.identity.clone(),
            ))
        })
    }

    fn validate_selected(
        &self,
        _selected: &FunctionBindingSelection,
        request: FunctionBindingRequest<'_>,
        control: &dyn PureCompileControl,
    ) -> Result<(), FunctionBindingError> {
        self.resolve(request, control).map(|_| ())
    }
}

impl FunctionBindingResolver for AuthoredScalar {
    fn begin_higher_order_binding(
        &self,
        ordinary: &[FunctionArgument],
        lambda_ordinal: usize,
        lambda_arities: &[usize],
        control: &dyn PureCompileControl,
    ) -> Result<HigherOrderBindingShape, FunctionBindingError> {
        let Some(lambda) = &self.lambda else {
            control.checkpoint(CompilePhase::FunctionSpecialization, 0)?;
            return Err(FunctionBindingError::NoMatchingOverload);
        };
        lambda
            .signature
            .begin(ordinary, lambda_ordinal, lambda_arities, control)
    }

    fn resolve(
        &self,
        request: FunctionBindingRequest<'_>,
        control: &dyn PureCompileControl,
    ) -> Result<FunctionBindingSelection, FunctionBindingError> {
        if let Some(part) = &self.lambda
            && request
                .arguments
                .iter()
                .any(|arg| matches!(arg, FunctionArgument::Lambda { .. }))
        {
            return part
                .signature
                .resolve(request, part.prepare.is_some(), control);
        }
        binding_scope(control, |work| {
            let arguments = request_arguments(request, work)?;
            let mut candidates = Vec::with_capacity(self.overloads.len());
            for (index, overload) in self.overloads.iter().enumerate() {
                work.step()?;
                let signature = match &overload.definition.signature {
                    ScalarPattern::Ordinary(signature) => signature,
                    ScalarPattern::Relation(relation) => {
                        return relation.select(&overload.identity, request, work);
                    }
                    ScalarPattern::Exact(pattern) => {
                        if pattern.automatic()
                            && let Some(selected) =
                                pattern.try_select(&overload.identity, request, arguments, work)?
                        {
                            return Ok(selected);
                        }
                        continue;
                    }
                };
                candidates.push(OverloadCandidate {
                    index,
                    signature,
                    canonical: &overload.canonical,
                    returns_null_on_unknown: returns_null_on_unknown(
                        FunctionKind::Scalar,
                        &overload.definition.effects.null_behavior,
                        arguments,
                        work,
                    )?,
                    result_type: overload.definition.result_type,
                });
            }
            if candidates.is_empty() {
                return Err(FunctionBindingError::NoMatchingOverload);
            }
            let (index, resolved) = select_authored_overload_observed(
                |index| &self.overloads[index].identity,
                &candidates,
                arguments,
                work,
            )?;
            Self::selection(&self.overloads[index], resolved, work)
        })
    }

    fn select_at_overload_observed(
        &self,
        overload: &FunctionOverloadId,
        request: FunctionBindingRequest<'_>,
        control: &dyn PureCompileControl,
    ) -> Result<FunctionBindingSelection, FunctionBindingError> {
        if let Some(part) = self.lambda_at(overload) {
            return part.signature.select(request, control);
        }
        binding_scope(control, |work| {
            let overload = self.overload(overload, work)?;
            let arguments = request_arguments(request, work)?;
            work.flush()?;
            let declared = match &overload.definition.signature {
                ScalarPattern::Ordinary(signature) => signature,
                ScalarPattern::Relation(relation) => {
                    return relation.select(&overload.identity, request, work);
                }
                ScalarPattern::Exact(pattern) => {
                    return pattern
                        .try_select(&overload.identity, request, arguments, work)?
                        .ok_or(FunctionBindingError::NoMatchingOverload);
                }
            };
            let mut decision = authored_decision_at_overload::<std::convert::Infallible>(
                declared,
                &overload.identity,
                arguments,
                None,
                work,
            )
            .map_err(FunctionBindingCreationFailure::into_pure)?;
            decision.finish_authored(arguments, overload.definition.result_type, work)?;
            Self::selection(overload, decision.into_signature(), work)
        })
    }

    fn validate_selected(
        &self,
        selected: &FunctionBindingSelection,
        request: FunctionBindingRequest<'_>,
        control: &dyn PureCompileControl,
    ) -> Result<(), FunctionBindingError> {
        self.validate_selected_in::<std::convert::Infallible>(selected, request, None, control)
            .map_err(FunctionBindingCreationFailure::into_pure)
    }
}

impl PureFunctionMetadataOwner for AuthoredScalar {
    fn binding_declaration(&self) -> &FunctionBindingDeclaration {
        &self.declaration
    }

    fn implementation_declarations(&self) -> &[PureImplementationDeclaration] {
        &self.implementations
    }

    fn preimage_hook(
        &self,
        overload: &FunctionOverloadId,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<Option<crate::preimage::PreimageHook>, FunctionBindingError> {
        if self.lambda_at(overload).is_some() {
            return Ok(None);
        }
        Ok(self.overload(overload, work)?.definition.preimage)
    }

    fn static_scalar_row_error_observed(
        &self,
        selected: &FunctionBindingSelection,
        control: &dyn PureCompileControl,
    ) -> Result<FunctionIntrinsicRowError, FunctionBindingError> {
        if let Some(part) = self.lambda_at(&selected.overload) {
            control.checkpoint(CompilePhase::FunctionSpecialization, 0)?;
            return Ok(part.signature.effects().own_row_error);
        }
        binding_scope(control, |work| {
            self.overload(&selected.overload, work)?
                .row_error(selected, work)
        })
    }

    fn static_scalar_data_effects_observed(
        &self,
        selected: &FunctionBindingSelection,
        control: &dyn PureCompileControl,
    ) -> Result<(FunctionIntrinsicRowError, bool), FunctionBindingError> {
        Ok((
            self.static_scalar_row_error_observed(selected, control)?,
            self.may_raise_invocation_data(&selected.overload),
        ))
    }

    // Design: ADR-0331 (docs/adr/ADR-0331-separate-byte-layout-admission-row-demand-and-materialization.md)
    fn admit_selected_profile_observed(
        &self,
        selected: &FunctionBindingSelection,
        logical_count: usize,
        control: &dyn PureCompileControl,
    ) -> Result<(), FunctionBindingError> {
        if self.lambda_at(&selected.overload).is_some() {
            control.checkpoint(CompilePhase::FunctionSpecialization, 0)?;
            return Ok(());
        }
        let unavailable =
            || FunctionBindingError::UnavailableImplementation(selected.overload.clone());
        binding_scope(control, |work| {
            #[cfg(any(test, novarocks_dev_controls))]
            self.check_fixture_support(selected)?;
            let overload = self.overload(&selected.overload, work)?;
            let FunctionResultType::Scalar(result) = &selected.result_type else {
                return Err(unavailable());
            };
            if selected.aggregate.is_some() || selected.argument_types.len() != logical_count {
                return Err(unavailable());
            }
            // Admission has the selected formals, not the SQL source expressions.
            // Replay only this signature. Never compete with another overload.
            let mut values = Vec::with_capacity(logical_count);
            for ty in &selected.argument_types {
                work.step()?;
                let FunctionArgumentType::Value(value) = ty else {
                    return Err(unavailable());
                };
                values.push(value.clone());
            }
            let arguments = ScalarTypes::from_values(&values).with_expected(result);
            work.flush()?;
            match &overload.definition.signature {
                ScalarPattern::Relation(relation) => {
                    relation
                        .result::<std::convert::Infallible>(&values, Some(result), None, work, None)
                        .map_err(FunctionBindingCreationFailure::into_pure)
                        .map_err(|e| match e {
                            FunctionBindingError::NoMatchingOverload => unavailable(),
                            other => other,
                        })?;
                }
                ScalarPattern::Exact(pattern) => {
                    if !pattern.accepts(arguments, result, work)? {
                        return Err(unavailable());
                    }
                }
                ScalarPattern::Ordinary(signature) => {
                    let mut decision = authored_decision_at_overload::<std::convert::Infallible>(
                        signature,
                        &overload.identity,
                        arguments,
                        None,
                        work,
                    )
                    .map_err(FunctionBindingCreationFailure::into_pure)
                    .map_err(|err| match err {
                        FunctionBindingError::NoMatchingOverload => unavailable(),
                        other => other,
                    })?;
                    decision.finish_authored(arguments, overload.definition.result_type, work)?;
                    let resolved = decision.into_signature();
                    if values.len() != resolved.argument_types.len()
                        || !binding_control::exact_type(result, &resolved.return_type, work)?
                    {
                        return Err(unavailable());
                    }
                    for (actual, declared) in values.iter().zip(&resolved.argument_types) {
                        if !binding_control::exact_type(actual, declared, work)? {
                            return Err(unavailable());
                        }
                    }
                    signature.require_operations(&overload.identity, &values, result, work)?;
                }
            }
            if let ScalarImplementation::Row(factory) = &overload.definition.implementation {
                let inputs = if matches!(
                    overload.definition.effects.argument_control,
                    super::ArgumentControl::NoArguments | super::ArgumentControl::TypeOnly
                ) {
                    &[][..]
                } else {
                    &selected.argument_types[..]
                };
                (factory.validate_layout)(inputs, result, work).map_err(|err| match err {
                    KernelFailure::CompileControl(error) => FunctionBindingError::Control(error),
                    _ => unavailable(),
                })?;
            }
            Ok(())
        })
    }

    fn admit_frozen_environment_observed(
        &self,
        selected: &FunctionBindingSelection,
        environment: &[SemanticParameterRef],
        parameters: &SemanticParameters,
        control: &dyn PureCompileControl,
    ) -> Result<(), FunctionBindingError> {
        if self.lambda_at(&selected.overload).is_some() {
            control.checkpoint(CompilePhase::FunctionSpecialization, 0)?;
            return environment.is_empty().then_some(()).ok_or_else(|| {
                FunctionBindingError::UnavailableImplementation(selected.overload.clone())
            });
        }
        binding_scope(control, |work| {
            self.check_environment(selected, environment, parameters, work)
        })
    }

    fn binding_resolver_owner(self: Arc<Self>) -> FunctionBindingResolverOwner {
        FunctionBindingResolverOwner::authored_scalar(self)
    }
}

impl AuthoredOverload {
    fn row_error(
        &self,
        selected: &FunctionBindingSelection,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<FunctionIntrinsicRowError, FunctionBindingError> {
        let declared = self.definition.effects.own_row_error;
        let Some(hook) = self.definition.static_row_error else {
            return Ok(declared);
        };
        work.flush()?;
        let actual = hook(selected, work)?;
        if declared == FunctionIntrinsicRowError::NoRowError && actual != declared {
            return Err(FunctionBindingError::InvalidBinding(
                "selected types widened the declared row error".into(),
            ));
        }
        Ok(actual)
    }
}

impl AuthoredScalar {
    fn check_environment(
        &self,
        selected: &FunctionBindingSelection,
        environment: &[SemanticParameterRef],
        parameters: &SemanticParameters,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<(), FunctionBindingError> {
        let unavailable =
            || FunctionBindingError::UnavailableImplementation(selected.overload.clone());
        let keys = &self
            .declaration
            .effect_declaration(&selected.overload)?
            .environment_dependencies;
        if environment.len() != keys.len() {
            return Err(unavailable());
        }
        for key in keys {
            let mut found = false;
            for reference in environment {
                work.step()?;
                if reference.expected_key == *key {
                    if found {
                        return Err(unavailable());
                    }
                    parameters.require(*reference).map_err(|_| unavailable())?;
                    found = true;
                }
            }
            if !found {
                return Err(unavailable());
            }
        }
        Ok(())
    }

    fn refine(
        &self,
        input: CallEffectInput<'_>,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<CallEffects, FunctionBindingError> {
        if input.kind != FunctionKind::Scalar || input.function_id != self.declaration.function_id()
        {
            return Err(FunctionBindingError::UnknownFunction);
        }
        if input.proof_scope != CallProofScope::Unconditional
            && input.proof_scope != input.context.proof_scope()
        {
            return Err(FunctionBindingError::InvalidBinding(
                "authored scalar has a foreign proof scope".into(),
            ));
        }
        let overload = self.overload(&input.selected.overload, work)?;
        let base = self
            .declaration
            .effect_declaration(&input.selected.overload)?;
        self.check_environment(input.selected, input.environment, input.parameters, work)?;
        let row_error = overload.row_error(input.selected, work)?;
        let effects = CallEffects {
            value_stability: base.value_stability,
            own_row_error: row_error,
            failure_behavior: base.failure_behavior,
            null_behavior: base.null_behavior.clone(),
            argument_control: base.argument_control,
            instance_state: base.instance_state,
            observable_effects: base.observable_effects,
            environment: input.environment.into(),
            proof_scope: input.proof_scope,
        };
        let effects = match overload.definition.refine_effects {
            Some(refine) => {
                work.flush()?;
                refine(input, effects, work)?
            }
            None => effects,
        };
        if effects.environment.as_ref() != input.environment {
            return Err(FunctionBindingError::InvalidBinding(
                "authored scalar changed its frozen environment".into(),
            ));
        }
        if row_error == FunctionIntrinsicRowError::NoRowError && effects.own_row_error != row_error
        {
            return Err(FunctionBindingError::InvalidBinding(
                "call refinement widened the selected row error".into(),
            ));
        }
        effects
            .validate_refinement(base, input.proof_scope)
            .map_err(|error| FunctionBindingError::InvalidBinding(error.to_string().into()))?;
        Ok(effects)
    }

    fn refine_with(
        &self,
        input: CallEffectInput<'_>,
        control: &dyn PureCompileControl,
        validate: impl FnOnce() -> Result<(), FunctionBindingError>,
    ) -> Result<CallEffects, FunctionEffectOwnerError<FunctionBindingError>> {
        if let Some(part) = self.lambda_at(&input.selected.overload) {
            return part.signature.refine(input, control, validate);
        }
        binding_scope(control, |work| {
            work.flush()?;
            validate()?;
            self.refine(input, work)
        })
        .map_err(effect_error)
    }

    fn prepare_with(
        &self,
        checked: Option<&CheckedCallEffectInput<'_>>,
        input: CallEffectInput<'_>,
        contract: Arc<ScalarCallContract>,
        control: &dyn PureCompileControl,
        validate: impl FnOnce() -> Result<(), FunctionBindingError>,
    ) -> Result<Arc<dyn PreparedScalarKernel>, KernelFailure> {
        let mut work = CompileCheckpoints::try_new(control, CompilePhase::FunctionSpecialization)
            .map_err(compile_failure)?;
        let result = (|| {
            work.step().map_err(compile_failure)?;
            if contract.function_id() != input.function_id
                || !std::ptr::eq(contract.selected(), input.selected)
                || CallEffectContext::from(contract.context()) != input.context
                || contract.decimal_overflow_policy() != input.decimal_overflow_policy
                || contract.call().logical_argument_count() != input.request.logical_argument_count
            {
                return Err(invalid(
                    "authored scalar preparation differs from its exact call",
                ));
            }
            work.flush().map_err(compile_failure)?;
            validate().map_err(preparation_error)?;
            #[cfg(any(test, novarocks_dev_controls))]
            self.check_fixture_support(input.selected)
                .map_err(preparation_error)?;
            if contract.effects() != &self.refine(input, &mut work).map_err(preparation_error)? {
                return Err(invalid(
                    "authored scalar preparation has stale refined effects",
                ));
            }
            let overload = self
                .overload(&input.selected.overload, &mut work)
                .map_err(preparation_error)?;
            work.flush().map_err(compile_failure)?;
            let prepared = match &overload.definition.implementation {
                ScalarImplementation::Row(factory) => match &overload.definition.signature {
                    ScalarPattern::Ordinary(signature) => factory.prepare_with_operations(
                        &signature.operations,
                        contract.clone(),
                        input.request,
                        control,
                    )?,
                    ScalarPattern::Exact(_) | ScalarPattern::Relation(_) => {
                        factory.prepare(contract.clone(), input.request, control)?
                    }
                },
                ScalarImplementation::Batch(factory) => {
                    let dependencies = super::FunctionDependencies::resolve(
                        &overload.definition.dependencies,
                        input.request,
                        checked.map(CheckedCallEffectInput::catalog),
                        control,
                    )?;
                    (factory.0)(contract.clone(), input.request, &dependencies, control)?
                }
            };
            if !Arc::ptr_eq(prepared.contract(), &contract) {
                return Err(invalid(
                    "scalar implementation prepared a foreign call contract",
                ));
            }
            Ok(prepared)
        })();
        work.finish_result(result, compile_failure)
    }
}

fn effect_error(error: FunctionBindingError) -> FunctionEffectOwnerError<FunctionBindingError> {
    match error {
        FunctionBindingError::Control(error) => FunctionEffectOwnerError::Control(error),
        other => FunctionEffectOwnerError::Owner(other),
    }
}

pub(super) fn preparation_error(error: FunctionBindingError) -> KernelFailure {
    match error {
        FunctionBindingError::Control(error) => compile_failure(error),
        other => invalid(&other.to_string()),
    }
}

impl FunctionEffectOwner for AuthoredScalar {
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
        self.refine_with(input, control, || {
            self.validate_selected(input.selected, input.request, control)
        })
    }

    fn validate_and_refine_checked(
        &self,
        input: CallEffectInput<'_>,
        checked: &CheckedCallEffectInput<'_>,
        control: &dyn PureCompileControl,
    ) -> Result<CallEffects, CheckedOwnerFailure<FunctionEffectOwnerError<Self::Error>>> {
        self.refine_with(input, control, || {
            checked.require_binding_author(self, input)
        })
        .map_err(CheckedOwnerFailure::Original)
    }
}

impl ScalarRegistration for AuthoredScalar {
    fn may_raise_invocation_data(&self, key: &FunctionOverloadId) -> bool {
        self.overloads
            .iter()
            .any(|o| &o.identity == key && o.definition.may_raise_invocation_data)
    }

    fn prepare_scalar(
        &self,
        input: CallEffectInput<'_>,
        checked: Option<&CheckedCallEffectInput<'_>>,
        contract: Arc<ScalarCallContract>,
        control: &dyn PureCompileControl,
    ) -> Result<Arc<dyn PreparedScalarKernel>, KernelFailure> {
        self.prepare_with(checked, input, contract, control, || match checked {
            Some(checked) => checked.require_binding_author(self, input),
            None => self.validate_selected(input.selected, input.request, control),
        })
    }
}

impl PureHigherOrderImplementation for AuthoredScalar {
    fn checked_higher_order_preparation(
        &self,
        overload: &FunctionOverloadId,
    ) -> Option<CheckedPureRoute<CheckedHigherOrderPreparation<Self>>> {
        self.lambda_at(overload)?.prepare?;
        Some(CheckedPureRoute::new(
            "array-sort-comparator-profile-v1",
            Self::prepare_higher_order_checked,
        ))
    }

    fn prepare_higher_order(
        &self,
        input: CallEffectInput<'_>,
        contract: Arc<HigherOrderCallContract>,
        body: LambdaBodyContracts,
        control: &dyn PureCompileControl,
    ) -> Result<Arc<dyn PreparedHigherOrderKernel>, KernelFailure> {
        let part = self
            .lambda_at(&input.selected.overload)
            .ok_or_else(|| invalid("missing higher-order overload"))?;
        part.signature
            .prepare_exact(part.prepare, input, contract, body, control, || {
                self.validate_selected(input.selected, input.request, control)
            })
    }

    fn prepare_higher_order_checked(
        &self,
        input: CallEffectInput<'_>,
        checked: &CheckedCallEffectInput<'_>,
        contract: Arc<HigherOrderCallContract>,
        body: LambdaBodyContracts,
        control: &dyn PureCompileControl,
    ) -> Result<Arc<dyn PreparedHigherOrderKernel>, CheckedOwnerFailure<KernelFailure>> {
        let part = self.lambda_at(&input.selected.overload).ok_or_else(|| {
            CheckedOwnerFailure::Original(invalid("missing higher-order overload"))
        })?;
        part.signature
            .prepare_exact(part.prepare, input, contract, body, control, || {
                checked.require_binding_author(self, input)
            })
            .map_err(CheckedOwnerFailure::Original)
    }
}
