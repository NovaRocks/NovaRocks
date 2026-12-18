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

//! The original ordered Trino overload selection algorithm.
use crate::{
    FunctionBindingCreationFailure, FunctionBindingError, FunctionResolutionError as ResolveError,
    FunctionValueType,
    authoring::{ResultTypeHook, ScalarResultType},
    binding_control::{self, ScalarTypes},
    scalar_construction::{
        Failure, ResolutionFailure, borrow_creator, with_binding_creation, with_resolution_creation,
    },
    signature::{BindMode, Bindings, JsonGroups, NestedRule, Signature, TypeSpec},
};
use arrow_schema::DataType;
use novarocks_scalar_types::{
    CompileCheckpoints, CompilePhase, PureCompileControl, ValueLogicalType,
    ValueSchemaCreationScope,
};

pub(crate) struct OverloadCandidate<'a> {
    pub(crate) index: usize,
    pub(crate) signature: &'a Signature,
    pub(crate) canonical: &'a str,
    pub(crate) returns_null_on_unknown: bool,
    pub(crate) result_type: Option<ResultTypeHook>,
}

pub(crate) fn returns_null_on_unknown(
    kind: crate::FunctionKind,
    behavior: &novarocks_scalar_types::FunctionNullBehavior,
    arguments: ScalarTypes<'_>,
    work: &mut CompileCheckpoints<'_>,
) -> Result<bool, novarocks_scalar_types::CompileControlError> {
    if kind != crate::FunctionKind::Scalar {
        return Ok(true);
    }
    for (position, argument) in arguments.iter().enumerate() {
        work.step()?;
        if argument.data_type() == &DataType::Null && behavior.rejects_null_at(position) {
            return Ok(true);
        }
    }
    Ok(false)
}

pub(crate) fn binding_resolution_error(error: ResolveError) -> FunctionBindingError {
    match error {
        ResolveError::UnknownFunction => FunctionBindingError::UnknownFunction,
        ResolveError::HiddenFunction => FunctionBindingError::HiddenFunction,
        ResolveError::NoMatchingSignature { .. } => FunctionBindingError::NoMatchingOverload,
        ResolveError::AmbiguousSignature {
            arguments,
            candidates,
        } => FunctionBindingError::AmbiguousOverload {
            arguments,
            candidates,
        },
        ResolveError::Control(error) => FunctionBindingError::Control(error),
        ResolveError::BadSignature(message) => FunctionBindingError::InvalidBinding(message.into()),
        ResolveError::ResultType(error) => FunctionBindingError::ValueType(error),
    }
}

fn ambiguity<'a, 's: 'a>(
    actuals: ScalarTypes<'_>,
    candidates: impl Iterator<Item = &'a ScalarValueSignatureDecision<'s>>,
) -> ResolveError {
    let arguments = actuals.iter().map(render_type).collect();
    let candidates = candidates
        .map(|candidate| {
            let arguments = candidate
                .argument_types
                .iter()
                .map(render_type)
                .collect::<Vec<_>>()
                .join(", ");
            format!(
                "({arguments}) -> {}",
                render_type(&candidate.checked_return_type)
            )
        })
        .collect();
    ResolveError::AmbiguousSignature {
        arguments,
        candidates,
    }
}

pub(crate) fn render_type(ty: &FunctionValueType) -> String {
    crate::signature::render_value_type(ty)
}

/// An instantiated overload with its exact logical and physical types.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ResolvedScalarValueSignature {
    pub argument_types: Vec<FunctionValueType>,
    pub return_type: FunctionValueType,
}

/// One accepted original pass. Argument authorization and its temporary
/// realization/Bindings retain their original algorithm and remain outside
/// this partial publication migration. The result is a borrowed recipe.
pub(crate) struct ScalarValueSignatureDecision<'a> {
    pub(crate) argument_types: Vec<FunctionValueType>,
    signature: &'a Signature,
    bindings: Bindings<'a>,
    // The original pass's return legality/physical hard-bound check still
    // constructs this temporary. It is not a borrowed source or new proof.
    // Removing it requires the sole layout preflight to support a borrowed
    // template; this partial checkpoint does not guess physical depth.
    checked_return_type: FunctionValueType,
}
impl ScalarValueSignatureDecision<'_> {
    pub(crate) fn result_recipe(
        &self,
        nullable: bool,
    ) -> super::scalar_type_recipe::ScalarTypeRecipe<'_> {
        super::scalar_type_recipe::ScalarTypeRecipe::new(
            &self.signature.ret,
            &self.bindings,
            nullable,
        )
    }
    pub(crate) fn diagnostic_return_type(&self) -> FunctionValueType {
        self.checked_return_type.clone()
    }
    pub(crate) fn finish_authored(
        &mut self,
        actuals: ScalarTypes<'_>,
        result_type: Option<ResultTypeHook>,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<(), FunctionBindingError> {
        self.finish_authored_in::<std::convert::Infallible>(actuals, result_type, None, work)
            .map_err(FunctionBindingCreationFailure::into_pure)
    }

    pub(crate) fn finish_authored_in<H>(
        &mut self,
        actuals: ScalarTypes<'_>,
        result_type: Option<ResultTypeHook>,
        creation: Option<&mut dyn ValueSchemaCreationScope<H>>,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<(), FunctionBindingCreationFailure<H>> {
        self.finish_candidate(actuals, result_type, creation, work)?;
        self.apply_result_layout(actuals, work)?;
        Ok(())
    }

    // Apply an explicit layout only after ranking. It cannot disqualify a
    // competing candidate or change the return type used in UNKNOWN ties.
    fn apply_result_layout(
        &mut self,
        actuals: ScalarTypes<'_>,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<(), FunctionBindingError> {
        let Some(expected) = actuals
            .expected()
            .filter(|_| self.signature.explicit_result_layout)
        else {
            return Ok(());
        };
        work.step()?;
        let declared = &self.checked_return_type;
        if declared.value_type().kind() != expected.value_type().kind()
            || declared.nullable() != expected.nullable()
            || !matches!(
                (declared.data_type(), expected.data_type()),
                (DataType::Utf8View, DataType::Utf8 | DataType::Utf8View)
                    | (
                        DataType::BinaryView,
                        DataType::Binary | DataType::BinaryView
                    )
            )
        {
            return Err(FunctionBindingError::InvalidBinding(
                "requested layout differs from the declared byte result".into(),
            ));
        }
        self.checked_return_type = expected.clone();
        Ok(())
    }

    fn finish_candidate<H>(
        &mut self,
        actuals: ScalarTypes<'_>,
        result_type: Option<ResultTypeHook>,
        creation: Option<&mut dyn ValueSchemaCreationScope<H>>,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<(), FunctionBindingCreationFailure<H>> {
        for (index, (actual, bound)) in actuals.iter().zip(&mut self.argument_types).enumerate() {
            work.step()?;
            if self.signature.nested_rule == Some(NestedRule::CollectionLength) {
                let same_offsets = match (actual.data_type(), bound.data_type()) {
                    (DataType::List(_), DataType::List(_))
                    | (DataType::LargeList(_), DataType::LargeList(_)) => true,
                    (DataType::Map(_, left), DataType::Map(_, right)) => left == right,
                    _ => false,
                };
                if same_offsets
                    && actual.logical_type() == ValueLogicalType::Physical
                    && bound.logical_type() == ValueLogicalType::Physical
                {
                    *bound = actual.clone();
                }
                continue;
            }
            // An equality lookup reads the original MAP. A missing key can
            // make its result NULL without widening the stored value field.
            // The probe still undergoes the selected key conversion.
            if let TypeSpec::Map(key, value) =
                signature_spec_at(self.signature, index, actuals.len())
                && matches!(
                    (key.as_ref(), value.as_ref()),
                    (TypeSpec::Any(_), TypeSpec::Any(_))
                )
                && self.signature.operations.iter().any(|(path, op)| {
                    path.argument == index
                        && path.steps == [crate::signature::TypeStep::Key]
                        && *op == crate::signature::NestedOperation::MapEqual
                })
                && let (DataType::Map(_, a), DataType::Map(_, b)) =
                    (actual.data_type(), bound.data_type())
                && a == b
                && let (Some(key), Some(value), Some(bound_key), Some(bound_value)) = (
                    actual.typed_binding().borrowed().child_at(0),
                    actual.typed_binding().borrowed().child_at(1),
                    bound.typed_binding().borrowed().child_at(0),
                    bound.typed_binding().borrowed().child_at(1),
                )
                && key.exactly_equals_observed(bound_key, || work.step())?
                && !value.value_type().nullable()
                && bound_value.value_type().nullable()
                && value
                    .same_physical_binding_ignoring_root_nullability_observed(bound_value, || {
                        work.step()
                    })?
            {
                *bound = actual.clone();
            }
            if let Some(NestedRule::MapProjection(step)) = self.signature.nested_rule
                && matches!(actual.data_type(), DataType::Map(..))
            {
                // Only the projected child must match the copy layout. Keep
                // the other child intact, including its comparison carrier.
                let ordinal = usize::from(step == crate::signature::TypeStep::Value);
                if let Some(source) = actual.typed_binding().borrowed().child_at(ordinal)
                    && let Some(target) = bound.typed_binding().borrowed().child_at(ordinal)
                    && source
                        .same_physical_binding_ignoring_root_nullability_observed(target, || {
                            work.step()
                        })?
                {
                    *bound = actual.clone();
                }
            }
            // Design: ADR-0330 (docs/adr/ADR-0330-commit-nested-scalar-output-at-the-parent-row.md)
            // Only direct ARRAY(T) permits retaining a required element.
            // The template still owns the result declaration. A fixed element
            // or any change below the copied root requires the chosen target.
            if let TypeSpec::List(item) = signature_spec_at(self.signature, index, actuals.len())
                && matches!(item.as_ref(), TypeSpec::Any(_))
                && matches!(
                    (actual.data_type(), bound.data_type()),
                    (DataType::List(_), DataType::List(_))
                        | (DataType::LargeList(_), DataType::LargeList(_))
                )
                && let Some(source) = actual.typed_binding().borrowed().child_at(0)
                && let Some(target) = bound.typed_binding().borrowed().child_at(0)
                && (!source.value_type().nullable() || target.value_type().nullable())
                && source
                    .same_physical_binding_ignoring_root_nullability_observed(target, || {
                        work.step()
                    })?
            {
                *bound = actual.clone();
            }
        }
        if let Some(result_type) = result_type {
            work.flush()?;
            let result = result_type(&self.argument_types, &self.checked_return_type, work)?;
            if matches!(self.signature.ret, TypeSpec::DecimalResult(_))
                && !matches!(result, ScalarResultType::Decimal128 { .. })
            {
                return Err(FunctionBindingError::InvalidBinding(
                    "derived decimal result requires a decimal recipe".into(),
                )
                .into());
            }
            self.checked_return_type = self.realize_authored_result(result, creation, work)?;
            binding_control::value_type(&self.checked_return_type, work)?;
        }
        Ok(())
    }

    fn realize_authored_result<H>(
        &self,
        result: ScalarResultType,
        creation: Option<&mut dyn ValueSchemaCreationScope<H>>,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<FunctionValueType, FunctionBindingCreationFailure<H>> {
        work.flush()?;
        with_binding_creation(creation, work, |creation| match result {
            ScalarResultType::Declared { nullable } => {
                creation.nullable(&self.checked_return_type, nullable)
            }
            ScalarResultType::Argument { index, nullable } => {
                let value = self.argument_types.get(index).ok_or_else(|| {
                    Failure::Rule("scalar result recipe references a missing argument".into())
                })?;
                if self.signature.nested_rule == Some(NestedRule::DirectArray(index)) {
                    let result = creation.ordinary_layout(value)?;
                    return creation.nullable(&result, nullable);
                }
                creation.nullable(value, nullable)
            }
            ScalarResultType::Child { path, nullable } => {
                let child = path.materialize(&self.argument_types, creation)?;
                let child = creation.ordinary_layout(&child)?;
                creation.nullable(&child, nullable)
            }
            ScalarResultType::Array { element, nullable } => {
                let child = element.materialize(&self.argument_types, creation)?;
                let child = creation.ordinary_layout(&child)?;
                crate::signature::declared_list_exact_with_construction(&child, nullable, creation)
            }
            ScalarResultType::Map {
                key,
                value,
                nullable,
            } => {
                let key = key.materialize(&self.argument_types, creation)?;
                let value = value.materialize(&self.argument_types, creation)?;
                let key = creation.ordinary_layout(&key)?;
                let value = creation.ordinary_layout(&value)?;
                crate::signature::declared_map_with_construction(&key, &value, nullable, creation)
            }
            ScalarResultType::Temporal { ty, nullable } => creation.temporal(ty, nullable),
            ScalarResultType::Decimal128 {
                precision,
                scale,
                nullable,
            } => creation.value(
                DataType::Decimal128(precision, scale),
                nullable,
                ValueLogicalType::Physical,
            ),
        })
    }

    pub(crate) fn into_signature(self) -> ResolvedScalarValueSignature {
        ResolvedScalarValueSignature {
            argument_types: self.argument_types,
            return_type: self.checked_return_type,
        }
    }

    fn materialize(
        self,
        _work: &mut CompileCheckpoints<'_>,
    ) -> Result<ResolvedScalarValueSignature, ResolveError> {
        Ok(ResolvedScalarValueSignature {
            argument_types: self.argument_types,
            return_type: self.checked_return_type,
        })
    }
}

impl Signature {
    fn needs_originals(&self) -> bool {
        matches!(
            self.nested_rule,
            Some(NestedRule::ArrayConstructor | NestedRule::CommonMaps)
        )
    }
}

/// Recheck the original overload without entering overload competition.
pub(crate) fn authored_decision_at_overload<'a, H>(
    signature: &'a Signature,
    identity: &crate::FunctionOverloadId,
    arguments: ScalarTypes<'_>,
    mut creation: Option<&mut dyn ValueSchemaCreationScope<H>>,
    work: &mut CompileCheckpoints<'_>,
) -> Result<ScalarValueSignatureDecision<'a>, FunctionBindingCreationFailure<H>> {
    if signature.needs_originals() {
        return original_collection_decision(signature, identity, arguments, creation, work);
    }
    match borrow_creator(&mut creation) {
        Some(creator) => scalar_value_decision_at_overload_with_creator_in(
            || Ok(signature),
            arguments,
            creator,
            work.control(),
        )
        .map_err(crate::scalar_construction::into_binding_creation),
        None => scalar_value_decision_at_overload(|| Ok(signature), arguments, work.control())
            .map_err(|error| binding_resolution_error(error).into()),
    }
}

fn original_collection_decision<'a, H>(
    signature: &'a Signature,
    identity: &crate::FunctionOverloadId,
    arguments: ScalarTypes<'_>,
    mut creation: Option<&mut dyn ValueSchemaCreationScope<H>>,
    work: &mut CompileCheckpoints<'_>,
) -> Result<ScalarValueSignatureDecision<'a>, FunctionBindingCreationFailure<H>> {
    use crate::signature::{
        declared_map_exact_values_with_construction, declared_map_with_construction,
    };
    use novarocks_scalar_types::{ArrayCommonRuleFailure as Rule, ArrayCommonTypeFailure};

    if !check_arity(signature, arguments.len()) {
        return Err(FunctionBindingError::NoMatchingOverload.into());
    }
    let constructing_array = signature.nested_rule == Some(NestedRule::ArrayConstructor);
    let (result, target) = if constructing_array {
        // Ordinary variable unification can anonymize unequal ROW labels.
        // The constructor must see the untouched argument list first.
        with_binding_creation(borrow_creator(&mut creation), work, |cx| {
            cx.array::<&FunctionValueType>(arguments.len())
        })?;
        let mut sources = Vec::with_capacity(arguments.len());
        for source in arguments.iter() {
            work.step()?;
            sources.push(source);
        }
        with_binding_creation(borrow_creator(&mut creation), work, |cx| {
            let result = novarocks_scalar_types::array_constructor_result_with_construction(
                &sources,
                cx.storage(),
                cx.observer(),
            )
            .map_err(|error| match error {
                ArrayCommonTypeFailure::Construction(error) => error,
                ArrayCommonTypeFailure::Rule(reason) => {
                    let reason = match reason {
                        Rule::IncompatibleDomains | Rule::IncompatibleScalarTypes => {
                            FunctionBindingError::NoMatchingOverload
                        }
                        Rule::UnreviewedHeterogeneousFamily
                        | Rule::UnreviewedLayoutReconciliation => {
                            FunctionBindingError::UnavailableImplementation(identity.clone())
                        }
                        Rule::NonnullableUnknown | Rule::MissingListChild => {
                            FunctionBindingError::InvalidBinding(
                                "ARRAY common source has contradictory type facts".into(),
                            )
                        }
                    };
                    Failure::Observer(reason.into())
                }
            })?;
            let target = cx
                .child(&result, 0)?
                .ok_or_else(|| Failure::Rule("array constructor result has no element".into()))?;
            Ok((result, target))
        })?
    } else {
        let mut sources = arguments.iter();
        let mut common = sources
            .next()
            .expect("common MAP signature has two required arguments")
            .clone();
        if !matches!(common.data_type(), DataType::Map(..) | DataType::Null) {
            return Err(FunctionBindingError::NoMatchingOverload.into());
        }
        for source in sources {
            work.step()?;
            if !matches!(source.data_type(), DataType::Map(..) | DataType::Null) {
                return Err(FunctionBindingError::NoMatchingOverload.into());
            }
            common = with_binding_creation(borrow_creator(&mut creation), work, |cx| {
                cx.trino_common(&common, source)
            })?
            .ok_or(FunctionBindingError::NoMatchingOverload)?;
        }
        let result = with_binding_creation(borrow_creator(&mut creation), work, |cx| {
            if common.data_type() == &DataType::Null {
                return declared_map_with_construction(&common, &common, true, cx);
            }
            let missing = || Failure::Rule("common MAP is missing a child".into());
            let key = cx.child(&common, 0)?.ok_or_else(missing)?;
            let value = cx.child(&common, 1)?.ok_or_else(missing)?;
            declared_map_exact_values_with_construction(&key, &value, common.nullable(), cx)
        })?;
        (result.clone(), result)
    };
    binding_control::value_type(&result, work)?;
    with_binding_creation(borrow_creator(&mut creation), work, |cx| {
        cx.array::<FunctionValueType>(arguments.len())
    })?;
    let mut argument_types = Vec::with_capacity(arguments.len());
    for source in arguments.iter() {
        work.step()?;
        let formal = with_binding_creation(borrow_creator(&mut creation), work, |cx| {
            cx.nullable(&target, source.nullable())
        })?;
        if constructing_array {
            if formal.value_type().contains_number_leaf() {
                if !novarocks_scalar_types::array_common_coercion_types_valid_observed(
                    source,
                    &formal,
                    || work.step(),
                )? {
                    return Err(FunctionBindingError::NoMatchingOverload.into());
                }
            } else {
                with_binding_creation(borrow_creator(&mut creation), work, |cx| {
                    crate::value_conversion::conversion_intermediate_type_with_construction(
                        source, &formal, cx,
                    )
                    .map_err(crate::scalar_construction::binding_owner_failure)
                })?;
            }
        }
        argument_types.push(formal);
    }
    if !signature.admits_nested(&argument_types, work)? {
        return Err(FunctionBindingError::NoMatchingOverload.into());
    }
    Ok(ScalarValueSignatureDecision {
        argument_types,
        signature,
        bindings: Bindings::default(),
        checked_return_type: result,
    })
}

pub(crate) fn select_overload_observed(
    candidates: &[OverloadCandidate<'_>],
    arguments: ScalarTypes<'_>,
    work: &mut CompileCheckpoints<'_>,
) -> Result<(usize, ResolvedScalarValueSignature), ResolveError> {
    select_overload_with(
        candidates,
        arguments,
        work,
        |error| error,
        |candidate, pass, work| {
            value_signature_decision_in_pass(candidate.signature, arguments, pass, work)
        },
    )
    .map(|(index, decision)| (index, decision.into_signature()))
}

pub(crate) fn select_authored_overload_observed<'id>(
    identity: impl Fn(usize) -> &'id crate::FunctionOverloadId,
    candidates: &[OverloadCandidate<'_>],
    arguments: ScalarTypes<'_>,
    work: &mut CompileCheckpoints<'_>,
) -> Result<(usize, ResolvedScalarValueSignature), FunctionBindingError> {
    let (index, mut decision) = select_overload_with(
        candidates,
        arguments,
        work,
        binding_resolution_error,
        |candidate, pass, work| {
            let signature = candidate.signature;
            let mut decision = if signature.needs_originals() {
                match original_collection_decision::<std::convert::Infallible>(
                    signature,
                    identity(candidate.index),
                    arguments,
                    None,
                    work,
                )
                .map_err(FunctionBindingCreationFailure::into_pure)
                {
                    Ok(decision) => decision,
                    Err(FunctionBindingError::NoMatchingOverload) => return Ok(None),
                    Err(error) => return Err(error),
                }
            } else {
                let Some(decision) =
                    value_signature_decision_in_pass(signature, arguments, pass, work)
                        .map_err(binding_resolution_error)?
                else {
                    return Ok(None);
                };
                decision
            };
            decision
                .finish_candidate::<std::convert::Infallible>(
                    arguments,
                    candidate.result_type,
                    None,
                    work,
                )
                .map_err(FunctionBindingCreationFailure::into_pure)?;
            Ok(Some(decision))
        },
    )?;
    decision.apply_result_layout(arguments, work)?;
    Ok((index, decision.into_signature()))
}

fn select_overload_with<'a, E>(
    candidates: &[OverloadCandidate<'a>],
    arguments: ScalarTypes<'_>,
    work: &mut CompileCheckpoints<'_>,
    map_error: impl Fn(ResolveError) -> E,
    mut instantiate: impl FnMut(
        &OverloadCandidate<'a>,
        MatchPass,
        &mut CompileCheckpoints<'_>,
    ) -> Result<Option<ScalarValueSignatureDecision<'a>>, E>,
) -> Result<(usize, ScalarValueSignatureDecision<'a>), E> {
    validate_value_arguments(arguments, work).map_err(&map_error)?;
    for pass in [MatchPass::Exact, MatchPass::Generic, MatchPass::Coercion] {
        let mut matches = Vec::new();
        for candidate in candidates {
            work.step().map_err(|error| map_error(error.into()))?;
            let signature = candidate.signature;
            // The storage profile matches an uninhabited key map exactly;
            // its value variables do not make it compete with Map<K, V>, K.
            let exact_map_profile = matches!(
                signature.args.first(),
                Some(TypeSpec::MapWithUninhabitedKey { .. })
            );
            let generic = !exact_map_profile && signature.args.iter().any(TypeSpec::is_generic);
            if matches!(pass, MatchPass::Exact) && generic
                || matches!(pass, MatchPass::Generic) && !generic
            {
                continue;
            }
            if let Some(decision) = instantiate(candidate, pass, work)? {
                matches.push((candidate.index, decision));
            }
        }
        if let Some((index, decision)) =
            select_match(matches, arguments, pass, candidates, work).map_err(&map_error)?
        {
            return Ok((index, decision));
        }
    }
    Err(map_error(ResolveError::NoMatchingSignature {
        candidates: candidates.len(),
    }))
}

pub(crate) fn resolve_scalar_value_signature_view_at_overload<'a>(
    signature: impl FnOnce() -> Result<&'a Signature, ResolveError>,
    arguments: ScalarTypes<'_>,
    control: &dyn PureCompileControl,
) -> Result<ResolvedScalarValueSignature, ResolveError> {
    decide_scalar_value_signature_at_overload(signature, arguments, control, |decision, work| {
        decision.materialize(work)
    })
}
pub(crate) fn scalar_value_decision_at_overload<'a>(
    signature: impl FnOnce() -> Result<&'a Signature, ResolveError>,
    arguments: ScalarTypes<'_>,
    control: &dyn PureCompileControl,
) -> Result<ScalarValueSignatureDecision<'a>, ResolveError> {
    decide_scalar_value_signature_at_overload(signature, arguments, control, |decision, _| {
        Ok(decision)
    })
}

fn decide_scalar_value_signature_at_overload<'a, T>(
    signature: impl FnOnce() -> Result<&'a Signature, ResolveError>,
    arguments: ScalarTypes<'_>,
    control: &dyn PureCompileControl,
    consume: impl FnOnce(
        ScalarValueSignatureDecision<'a>,
        &mut CompileCheckpoints<'_>,
    ) -> Result<T, ResolveError>,
) -> Result<T, ResolveError> {
    decide_scalar_value_signature_with_creation::<T, std::convert::Infallible>(
        signature,
        arguments,
        control,
        None,
        |decision, work| consume(decision, work).map_err(Into::into),
    )
    .map_err(ResolutionFailure::into_pure)
}
pub(crate) fn scalar_value_decision_at_overload_with_creator_in<'a, H>(
    signature: impl FnOnce() -> Result<&'a Signature, ResolveError>,
    arguments: ScalarTypes<'_>,
    creation: &mut dyn novarocks_scalar_types::ValueSchemaCreationScope<H>,
    control: &dyn PureCompileControl,
) -> Result<ScalarValueSignatureDecision<'a>, ResolutionFailure<H>> {
    decide_scalar_value_signature_with_creation(
        signature,
        arguments,
        control,
        Some(creation),
        |decision, _| Ok(decision),
    )
}
fn decide_scalar_value_signature_with_creation<'a, T, H>(
    signature: impl FnOnce() -> Result<&'a Signature, ResolveError>,
    arguments: ScalarTypes<'_>,
    control: &dyn PureCompileControl,
    mut creation: Option<&mut dyn novarocks_scalar_types::ValueSchemaCreationScope<H>>,
    consume: impl FnOnce(
        ScalarValueSignatureDecision<'a>,
        &mut CompileCheckpoints<'_>,
    ) -> Result<T, ResolutionFailure<H>>,
) -> Result<T, ResolutionFailure<H>> {
    value_resolution_scope_with_creation(control, |work| {
        let signature = signature()?;
        validate_value_arguments(arguments, work)?;
        for pass in [MatchPass::Exact, MatchPass::Coercion] {
            work.step()?;
            if let Some(resolved) = value_signature_decision_with_creation(
                signature,
                arguments,
                pass,
                work,
                borrow_creator(&mut creation),
            )? {
                return consume(resolved, work);
            }
        }
        Err(ResolveError::NoMatchingSignature { candidates: 1 }.into())
    })
}

fn binding_to_resolution(error: crate::FunctionBindingError) -> ResolveError {
    match error {
        crate::FunctionBindingError::Control(error) => ResolveError::Control(error),
        other => ResolveError::BadSignature(other.to_string()),
    }
}

pub(crate) fn value_resolution_scope<T>(
    control: &dyn PureCompileControl,
    body: impl FnOnce(&mut CompileCheckpoints<'_>) -> Result<T, ResolveError>,
) -> Result<T, ResolveError> {
    value_resolution_scope_with_creation::<T, std::convert::Infallible>(control, |work| {
        body(work).map_err(Into::into)
    })
    .map_err(ResolutionFailure::into_pure)
}
fn value_resolution_scope_with_creation<T, H>(
    control: &dyn PureCompileControl,
    body: impl FnOnce(&mut CompileCheckpoints<'_>) -> Result<T, ResolutionFailure<H>>,
) -> Result<T, ResolutionFailure<H>> {
    let mut work = CompileCheckpoints::try_new(control, CompilePhase::FunctionSpecialization)?;
    let result = body(&mut work);
    work.finish_result(result, ResolutionFailure::from)
}

pub(crate) fn validate_value_arguments(
    arguments: ScalarTypes<'_>,
    work: &mut CompileCheckpoints<'_>,
) -> Result<(), ResolveError> {
    for argument in arguments.iter().chain(arguments.expected()) {
        work.step()?;
        binding_control::value_type(argument, work).map_err(binding_to_resolution)?;
    }
    Ok(())
}

#[derive(Clone, Copy)]
enum MatchPass {
    Exact,
    Generic,
    Coercion,
}

fn select_match<'a>(
    matches: Vec<(usize, ScalarValueSignatureDecision<'a>)>,
    actuals: ScalarTypes<'_>,
    pass: MatchPass,
    candidates: &[OverloadCandidate<'_>],
    work: &mut CompileCheckpoints<'_>,
) -> Result<Option<(usize, ScalarValueSignatureDecision<'a>)>, ResolveError> {
    if !matches!(pass, MatchPass::Coercion) || matches.len() <= 1 {
        return unique_match(matches, actuals);
    }

    // Compare each bound argument list against the other candidate's declared
    // signature. The declaration still contains its type variables.
    let mut specific: Vec<usize> = Vec::new();
    for (position, (_, decision)) in matches.iter().enumerate() {
        let arguments = ScalarTypes::from_values(&decision.argument_types);
        let old_len = specific.len();
        for index in (0..old_len).rev() {
            let other = &matches[specific[index]].1;
            if value_signature_decision_in_pass(other.signature, arguments, pass, work)?.is_some() {
                specific.remove(index);
            }
        }
        if specific.len() < old_len {
            specific.push(position);
            continue;
        }
        let mut less_specific = false;
        for &index in &specific {
            let arguments = ScalarTypes::from_values(&matches[index].1.argument_types);
            if value_signature_decision_in_pass(decision.signature, arguments, pass, work)?
                .is_some()
            {
                less_specific = true;
                break;
            }
        }
        if !less_specific {
            specific.push(position);
        }
    }
    if let [winner] = specific.as_slice() {
        return Ok(matches.into_iter().nth(*winner));
    }

    if actuals
        .iter()
        .any(|actual| actual.data_type() == &DataType::Null)
    {
        let mut unknown_only = Vec::new();
        for (index, (_, decision)) in matches.iter().enumerate() {
            let mut only_unknown = true;
            for (actual, target) in actuals.iter().zip(&decision.argument_types) {
                work.step()?;
                if actual.data_type() != &DataType::Null
                    && !novarocks_scalar_types::trino_same_type(
                        actual.value_type(),
                        target.value_type(),
                        work,
                    )?
                {
                    only_unknown = false;
                    break;
                }
            }
            if only_unknown {
                unknown_only.push(index);
            }
        }
        if let [winner] = unknown_only.as_slice() {
            return Ok(matches.into_iter().nth(*winner));
        }
        if !unknown_only.is_empty() {
            specific = unknown_only;
        }

        // If every candidate has the same result type and a strict UNKNOWN
        // position, their typed NULL is the same and the stable signature
        // can break the tie.
        let result = matches[specific[0]].1.checked_return_type.value_type();
        let mut winner = None;
        for &index in &specific {
            work.step()?;
            let decision = &matches[index].1;
            let candidate = candidates
                .iter()
                .find(|candidate| candidate.index == matches[index].0)
                .expect("bound decision identifies an original candidate");
            let signature = candidate.canonical;
            if !candidate.returns_null_on_unknown
                || !novarocks_scalar_types::trino_same_type(
                    result,
                    decision.checked_return_type.value_type(),
                    work,
                )?
            {
                winner = None;
                break;
            }
            if winner
                .as_ref()
                .is_none_or(|(_, previous)| previous < &signature)
            {
                winner = Some((index, signature));
            }
        }
        if let Some((index, _)) = winner {
            return Ok(matches.into_iter().nth(index));
        }
    }

    Err(ambiguity(
        actuals,
        specific.iter().map(|&index| &matches[index].1),
    ))
}

fn unique_match<'a>(
    mut matches: Vec<(usize, ScalarValueSignatureDecision<'a>)>,
    actuals: ScalarTypes<'_>,
) -> Result<Option<(usize, ScalarValueSignatureDecision<'a>)>, ResolveError> {
    match matches.len() {
        0 => Ok(None),
        1 => Ok(matches.pop()),
        _ => Err(ambiguity(
            actuals,
            matches.iter().map(|(_, decision)| decision),
        )),
    }
}

fn value_signature_decision_in_pass<'a>(
    signature: &'a Signature,
    arguments: ScalarTypes<'_>,
    pass: MatchPass,
    work: &mut CompileCheckpoints<'_>,
) -> Result<Option<ScalarValueSignatureDecision<'a>>, ResolveError> {
    value_signature_decision_with_creation::<std::convert::Infallible>(
        signature, arguments, pass, work, None,
    )
    .map_err(ResolutionFailure::into_pure)
}
fn value_signature_decision_with_creation<'a, H>(
    signature: &'a Signature,
    arguments: ScalarTypes<'_>,
    pass: MatchPass,
    work: &mut CompileCheckpoints<'_>,
    mut creation: Option<&mut dyn novarocks_scalar_types::ValueSchemaCreationScope<H>>,
) -> Result<Option<ScalarValueSignatureDecision<'a>>, ResolutionFailure<H>> {
    if !check_arity(signature, arguments.len()) {
        return Ok(None);
    }
    let allow_coercion = matches!(pass, MatchPass::Coercion);
    if allow_coercion && signature.exact_inputs {
        return Ok(None);
    }
    let mode = if allow_coercion {
        BindMode::TrinoCoercion
    } else {
        BindMode::Strict
    };
    let preserve_arrays = signature.preserves_array_pair(arguments);
    let mut bindings = Bindings::default();
    for (index, actual) in arguments.iter().enumerate() {
        work.step()?;
        work.flush()?;
        if preserve_arrays {
            continue;
        }
        if signature.nested_rule == Some(NestedRule::Range)
            && index < 2
            && let TypeSpec::Timestamp(name) = signature.args[0]
        {
            // A leading UNKNOWN does not impose its default precision on a
            // known endpoint. Ordinary clock templates keep their own rule.
            if index == 0
                && !with_resolution_creation(borrow_creator(&mut creation), work, |cx| {
                    bindings.bind_common_endpoints(
                        name,
                        actual,
                        arguments.get(1).expect("range endpoint"),
                        cx,
                    )
                })?
            {
                return Ok(None);
            }
            continue;
        }
        let spec = signature_spec_at(signature, index, arguments.len());
        if signature.json_groups.is_some() {
            // Constructors consume already lowered inputs. A typed NULL
            // stays in its own group, an untyped argument is not a JSON value.
            let admitted = match spec {
                TypeSpec::JsonText => crate::json_sql::is_text(actual),
                TypeSpec::Json => crate::json_sql::is_json(actual),
                _ => false,
            };
            if !admitted {
                return Ok(None);
            }
            continue;
        }
        if allow_coercion
            && index == 1
            && let (TypeSpec::Any(probe), TypeSpec::Map(key, _)) =
                (spec, signature_spec_at(signature, 0, arguments.len()))
            && matches!(key.as_ref(), TypeSpec::Any(map_key) if map_key == probe)
            && let Some(key) = bindings.lookup_value_borrowed(probe)
        {
            // A lookup coerces its probe to the existing key type. Widening
            // the binding would demand a different MAP and change key identity.
            if !novarocks_scalar_types::trino_can_coerce(
                actual.value_type(),
                key.value_type(),
                work,
            )? {
                return Ok(None);
            }
            continue;
        }
        let matched = with_resolution_creation(borrow_creator(&mut creation), work, |creation| {
            super::signature::unify_value_with_construction(
                spec,
                actual,
                &mut bindings,
                mode,
                creation,
            )
        })?;
        if !matched {
            return Ok(None);
        }
    }
    with_resolution_creation(borrow_creator(&mut creation), work, |creation| {
        creation.array::<FunctionValueType>(arguments.len())
    })?;
    let mut argument_types = Vec::with_capacity(arguments.len());
    for (index, actual) in arguments.iter().enumerate() {
        work.step()?;
        // Recursive realization/domain recipes retain their existing policies;
        // their opaque internal allocation work is not certified by this step.
        work.flush()?;
        let spec = signature_spec_at(signature, index, arguments.len());
        let target = match spec {
            // A direct ROW pattern has distinct, unshared field variables.
            // Unification checked their positions. Keep the actual names and
            // layouts, realizing an anonymous ROW only for untyped inputs.
            TypeSpec::List(item)
                if signature.nested_rule == Some(NestedRule::DirectArray(index))
                    && matches!(item.as_ref(), TypeSpec::Row(_))
                    && matches!(actual.data_type(), DataType::List(field) | DataType::LargeList(field)
                        if matches!(field.data_type(), DataType::Struct(_))) =>
            {
                actual.clone()
            }
            TypeSpec::Comparison(_) if preserve_arrays => actual.clone(),
            TypeSpec::AnyType
            | TypeSpec::JsonText
            | TypeSpec::JsonBinary
            | TypeSpec::JsonDocument
            | TypeSpec::SqlDecimal => actual.clone(),
            TypeSpec::AnyDecimal128 if matches!(actual.data_type(), DataType::Decimal128(..)) => {
                actual.clone()
            }
            TypeSpec::AnyDecimal128 => return Ok(None),
            spec => with_resolution_creation(borrow_creator(&mut creation), work, |creation| {
                super::signature::realize_value_with_construction(
                    spec,
                    &bindings,
                    actual.nullable() || actual.data_type() == &DataType::Null,
                    creation,
                )
            })?,
        };
        binding_control::value_type(&target, work).map_err(binding_to_resolution)?;
        work.flush()?;
        let applies = if allow_coercion {
            novarocks_scalar_types::trino_can_coerce(
                actual.value_type(),
                target.value_type(),
                work,
            )?
        } else {
            novarocks_scalar_types::trino_same_type(actual.value_type(), target.value_type(), work)?
        };
        if !applies {
            return Ok(None);
        }
        if (signature.nested_rule == Some(NestedRule::DirectArray(index))
            || signature.nested_rule == Some(NestedRule::ArrayOfRows))
            && matches!(
                actual.data_type(),
                DataType::List(_) | DataType::LargeList(_)
            )
            && novarocks_scalar_types::trino_same_type(
                actual.value_type(),
                target.value_type(),
                work,
            )?
        {
            argument_types.push(actual.clone());
            continue;
        }
        // Direct byte readers accept an exact offset input. This does not
        // select the result layout or participate in a shared type variable.
        // Compound targets and semantic coercions keep their full recipes.
        let direct = matches!(
            (spec, actual.data_type(), target.data_type()),
            (
                TypeSpec::Utf8 | TypeSpec::Character(..),
                DataType::Utf8,
                DataType::Utf8View
            ) | (TypeSpec::Binary, DataType::Binary, DataType::BinaryView)
        );
        // Comparisons produce a boolean, and compare two identical offsets
        // directly. Mixed layouts still require the selected common type.
        let comparable = matches!(spec, TypeSpec::Comparison(_))
            && matches!(actual.data_type(), DataType::Utf8 | DataType::Binary)
            && arguments.len() == 2
            && arguments.get(1 - index).is_some_and(|peer| {
                peer.data_type() == actual.data_type()
                    && peer.value_type().kind() == actual.value_type().kind()
            });
        let target =
            if (direct || comparable) && actual.value_type().kind() == target.value_type().kind() {
                actual.clone()
            } else {
                target
            };
        if signature.exact_inputs
            && !binding_control::exact_type(actual, &target, work).map_err(binding_to_resolution)?
        {
            return Ok(None);
        }
        // ARRAY(T) and each matching element probe must fit the reviewed
        // ARRAY coercion domain before the candidate enters ranking.
        let common_array = match spec {
            TypeSpec::List(item) => matches!(item.as_ref(), TypeSpec::Any(_)),
            TypeSpec::Any(_) => signature.args.iter().any(
                |parameter| matches!(parameter, TypeSpec::List(item) if item.as_ref() == spec),
            ),
            _ => false,
        };
        if common_array
            && !novarocks_scalar_types::array_common_coercion_types_valid_observed(
                actual,
                &target,
                || work.step(),
            )?
        {
            return Ok(None);
        }
        argument_types.push(target);
    }
    if !signature.admits_pair_or_sequence(&argument_types, work)?
        || !signature
            .admits_nested(&argument_types, work)
            .map_err(binding_to_resolution)?
    {
        return Ok(None);
    }
    work.flush()?;
    // A result hook computing a decimal shape receives the bound source
    // declaration. No guessed precision or scale is published as the result.
    let result_spec = if matches!(signature.ret, TypeSpec::DecimalResult(_)) {
        &signature.args[0]
    } else {
        &signature.ret
    };
    let result_nullable = !matches!(signature.args.as_slice(), [TypeSpec::Extrema(_)])
        || argument_types.iter().any(FunctionValueType::nullable);
    let checked_return_type =
        with_resolution_creation(borrow_creator(&mut creation), work, |creation| {
            use super::scalar_type_recipe::ScalarTypeRecipe;
            if matches!(
                signature.nested_rule,
                Some(NestedRule::Range | NestedRule::ArrayOfRows)
            ) {
                let TypeSpec::List(element) = result_spec else {
                    return Err(Failure::Rule("collection result requires a List".into()));
                };
                let item = ScalarTypeRecipe::new(element, &bindings, false)
                    .materialize_with_construction(creation)?;
                return crate::signature::declared_list_exact_with_construction(
                    &item,
                    signature.nested_rule == Some(NestedRule::ArrayOfRows)
                        || argument_types.iter().any(FunctionValueType::nullable),
                    creation,
                );
            }
            ScalarTypeRecipe::new(result_spec, &bindings, result_nullable)
                .materialize_with_construction(creation)
        })?;
    binding_control::value_type(&checked_return_type, work).map_err(binding_to_resolution)?;
    Ok(Some(ScalarValueSignatureDecision {
        argument_types,
        signature,
        bindings,
        checked_return_type,
    }))
}

fn check_arity(sig: &Signature, n_args: usize) -> bool {
    if sig.json_groups == Some(JsonGroups::Pairs) {
        return n_args.is_multiple_of(2);
    }
    if sig.variadic {
        // At least the non-variadic prefix must be present; the last spec
        // covers all trailing positions.
        !sig.args.is_empty()
            && n_args >= sig.args.len() - 1
            && (n_args > 0 || !matches!(sig.args.as_slice(), [TypeSpec::Extrema(_)]))
    } else {
        sig.args.len() == n_args
    }
}

fn signature_spec_at(sig: &Signature, idx: usize, count: usize) -> &TypeSpec {
    if sig.json_groups == Some(JsonGroups::Pairs) {
        &sig.args[usize::from(idx >= count / 2)]
    } else if sig.variadic && idx >= sig.args.len() - 1 {
        sig.args
            .last()
            .expect("variadic signature must have at least one spec")
    } else {
        &sig.args[idx]
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::signature::CharacterWidth;
    use novarocks_scalar_types::TemporalType;
    use novarocks_scalar_types::{
        CharacterKind, CharacterType, ValueKind, ValueLayout, ValueTypeRef,
        ValueTypeStorageLifetime,
    };
    fn choose(
        signatures: &[Signature],
        arguments: &[FunctionValueType],
    ) -> Result<(usize, ResolvedScalarValueSignature), ResolveError> {
        let canonical: Vec<_> = signatures.iter().map(Signature::canonical).collect();
        let candidates: Vec<_> = signatures
            .iter()
            .zip(&canonical)
            .enumerate()
            .map(|(index, (signature, canonical))| OverloadCandidate {
                index,
                signature,
                canonical,
                returns_null_on_unknown: false,
                result_type: None,
            })
            .collect();
        value_resolution_scope(crate::binding_test_control(), |work| {
            select_overload_observed(&candidates, ScalarTypes::from_values(arguments), work)
        })
    }

    fn authored(
        signature: &Signature,
        inputs: &[FunctionValueType],
    ) -> ResolvedScalarValueSignature {
        value_resolution_scope(crate::binding_test_control(), |work| {
            let arguments = ScalarTypes::from_values(inputs);
            let (_, bound) = select_authored_overload_observed(
                |_| unreachable!("ordinary test signature"),
                &[OverloadCandidate {
                    index: 0,
                    signature,
                    canonical: &signature.canonical(),
                    returns_null_on_unknown: false,
                    result_type: None,
                }],
                arguments,
                work,
            )
            .map_err(binding_to_resolution)?;
            Ok(bound)
        })
        .unwrap()
    }

    #[test]
    fn fixed_array_targets_and_exact_wildcards_are_independent() {
        let text = FunctionValueType::new(DataType::Utf8, false);
        let array = FunctionValueType::new(
            DataType::List(std::sync::Arc::new(arrow_schema::Field::new(
                "coord",
                DataType::Utf8,
                false,
            ))),
            true,
        );
        let signature = Signature::new(
            vec![
                TypeSpec::AnyType,
                TypeSpec::Utf8,
                TypeSpec::List(Box::new(TypeSpec::Utf8)),
            ],
            TypeSpec::Utf8,
        );
        let bound = authored(&signature, &[text.clone(), text.clone(), array]);
        assert_eq!(bound.argument_types[0], text);
        assert_eq!(bound.argument_types[1], text);
        let DataType::List(field) = bound.argument_types[2].data_type() else {
            panic!("expected List")
        };
        assert_eq!(
            field.as_ref(),
            &arrow_schema::Field::new("item", DataType::Utf8View, true)
        );
        assert!(bound.argument_types[2].nullable());
        assert_eq!(
            bound.return_type,
            FunctionValueType::new(DataType::Utf8View, true)
        );
    }

    #[test]
    fn direct_array_variables_keep_only_copyable_elements_and_merge_offsets() {
        let array = TypeSpec::List(Box::new(TypeSpec::Any("T")));
        let signature = Signature::variadic(vec![array.clone()], array);
        let list = |item, nullable| {
            DataType::List(std::sync::Arc::new(arrow_schema::Field::new(
                "item", item, nullable,
            )))
        };
        let required = FunctionValueType::new(list(DataType::Int32, false), false);
        let bound = authored(&signature, &[required.clone(), required.clone()]);
        assert_eq!(bound.argument_types, [required.clone(), required]);
        assert_eq!(
            bound.return_type,
            FunctionValueType::new(list(DataType::Int32, true), true)
        );

        let nested = |inner_nullable| {
            FunctionValueType::new(list(list(DataType::Int32, inner_nullable), false), false)
        };
        let bound = authored(&signature, &[nested(false), nested(true)]);
        let widened = list(list(DataType::Int32, true), true);
        assert_eq!(
            bound.argument_types[0],
            FunctionValueType::new(widened.clone(), false)
        );
        assert_eq!(bound.argument_types[1], nested(true));
        assert_eq!(bound.return_type, FunctionValueType::new(widened, true));

        let large = |kind| {
            DataType::LargeList(std::sync::Arc::new(arrow_schema::Field::new(
                "item", kind, true,
            )))
        };
        let small = FunctionValueType::new(list(DataType::Binary, false), false);
        let wide = FunctionValueType::new(large(DataType::LargeBinary), false);
        for inputs in [[small.clone(), wide.clone()], [wide, small]] {
            let bound = authored(&signature, &inputs);
            let expected = FunctionValueType::new(large(DataType::BinaryView), false);
            assert_eq!(bound.argument_types, [expected.clone(), expected]);
            assert_eq!(
                bound.return_type,
                FunctionValueType::new(large(DataType::BinaryView), true)
            );
        }
    }

    #[test]
    fn mutually_applicable_signatures_select_the_later_candidate() {
        let unbounded = Signature::new(vec![TypeSpec::Utf8], TypeSpec::Int64);
        let bounded = Signature::new(
            vec![TypeSpec::Character(
                CharacterKind::Varchar,
                CharacterWidth::Argument("x"),
            )],
            TypeSpec::Int32,
        );
        let source = [character(CharacterKind::Char, 3, false)];
        for [a, b] in [[unbounded.clone(), bounded.clone()], [bounded, unbounded]] {
            assert_eq!(choose(&[a, b], &source).unwrap().0, 1);
        }
    }

    #[test]
    fn one_way_numeric_specificity_is_independent_of_declaration_order() {
        let integral = Signature::new(vec![TypeSpec::Int64], TypeSpec::Int64);
        let double = Signature::new(vec![TypeSpec::Float64], TypeSpec::Float64);
        let source = [FunctionValueType::new(DataType::Int32, false)];
        for signatures in [[integral.clone(), double.clone()], [double, integral]] {
            assert_eq!(
                choose(&signatures, &source)
                    .unwrap()
                    .1
                    .return_type
                    .data_type(),
                &DataType::Int64
            );
        }
    }

    #[test]
    fn incomparable_candidates_include_exact_argument_and_result_types() {
        let text = Signature::new(vec![TypeSpec::Utf8], TypeSpec::Int64);
        let binary = Signature::new(vec![TypeSpec::Binary], TypeSpec::Int64);
        let source = [FunctionValueType::new(DataType::Null, true)];
        for candidates in [[text.clone(), binary.clone()], [binary, text]] {
            let ResolveError::AmbiguousSignature {
                arguments,
                candidates,
            } = choose(&candidates, &source).unwrap_err()
            else {
                panic!("expected ambiguity")
            };
            assert_eq!(&*arguments, &["unknown"]);
            assert_eq!(candidates.len(), 2);
            assert!(
                candidates
                    .iter()
                    .any(|signature| signature == "(varchar) -> bigint")
            );
            assert!(
                candidates
                    .iter()
                    .any(|signature| signature == "(varbinary) -> bigint")
            );
        }
    }

    fn timestamp(kind: TemporalType) -> FunctionValueType {
        let storage = ValueTypeStorageLifetime::pure();
        let ty = ValueTypeRef::try_new(ValueKind::Temporal(kind), true, storage.clone()).unwrap();
        let layout = ValueLayout::try_new(&kind.carrier(), storage).unwrap();
        FunctionValueType::try_from_value(ty, layout).unwrap()
    }

    #[test]
    fn timestamp_precision_unifies_and_is_reused_in_the_result() {
        use novarocks_scalar_types::TemporalPrecision;
        let stamp = TypeSpec::Timestamp("p");
        let one = timestamp(TemporalType::Timestamp(TemporalPrecision::DEFAULT));
        let two = timestamp(TemporalType::Timestamp(TemporalPrecision::PICOSECONDS));
        let signatures = [Signature::new(vec![stamp.clone(), stamp.clone()], stamp)];
        let (_, result) = choose(&signatures, &[one, two.clone()]).unwrap();
        assert_eq!(result.argument_types, [two.clone(), two.clone()]);
        assert_eq!(result.return_type, two);
    }

    #[test]
    fn date_is_more_specific_than_either_timestamp_for_bare_null() {
        let date = Signature::new(vec![TypeSpec::Date], TypeSpec::Date);
        let stamp = Signature::new(vec![TypeSpec::Timestamp("p")], TypeSpec::Date);
        let zoned = Signature::new(vec![TypeSpec::TimestampWithTimeZone("p")], TypeSpec::Date);
        let unknown = [FunctionValueType::new(DataType::Null, true)];
        for signatures in [
            [date.clone(), stamp.clone(), zoned.clone()],
            [zoned, stamp, date],
        ] {
            assert_eq!(
                choose(&signatures, &unknown).unwrap().1.argument_types[0].data_type(),
                &DataType::Date32
            );
        }
    }

    #[test]
    fn unknown_preference_preserves_all_interval_fields_and_both_operand_orders() {
        use crate::signature::IntervalPattern::*;
        use novarocks_scalar_types::{IntervalField::*, IntervalQualifier, TemporalPrecision as P};
        let null = FunctionValueType::new(DataType::Null, true);
        for (start, end, independent, shift, short, full) in [
            (
                Day,
                Second,
                DayTime,
                DayToSecond,
                "interval day(9)",
                "interval day(9) to second(6)",
            ),
            (
                Year,
                Month,
                YearMonth,
                YearToMonth,
                "interval year(9)",
                "interval year(9) to month",
            ),
        ] {
            let interval = |end: novarocks_scalar_types::IntervalField| {
                timestamp(TemporalType::Interval(
                    IntervalQualifier::new(start, end, 9, end.default_fractional_precision())
                        .unwrap(),
                ))
            };
            let narrow = interval(start);
            let wide = interval(end);
            assert_eq!(render_type(&narrow), short);
            assert_eq!(render_type(&wide), full);
            for reverse in [false, true] {
                let pair = |mut args: Vec<TypeSpec>, ret| {
                    if reverse {
                        args.reverse();
                    }
                    Signature::new(args, ret)
                };
                let input = |known: &FunctionValueType| {
                    if reverse {
                        [known.clone(), null.clone()]
                    } else {
                        [null.clone(), known.clone()]
                    }
                };
                let delta = TypeSpec::Interval(independent, "u");
                let sum = pair(
                    vec![delta.clone(), TypeSpec::Interval(independent, "i")],
                    delta,
                );
                let translate = pair(
                    vec![TypeSpec::Date, TypeSpec::Interval(shift, "i")],
                    TypeSpec::Date,
                );
                let (_, translated) =
                    choose(std::slice::from_ref(&translate), &input(&narrow)).unwrap();
                let known = usize::from(!reverse);
                let target = &translated.argument_types[known];
                let expected = TemporalType::Interval(
                    IntervalQualifier::new(start, end, 9, P::WHOLE_SECONDS).unwrap(),
                );
                assert_eq!(target.value_type().temporal(), Some(expected));
                assert_ne!(target, &narrow);
                for signatures in [[sum.clone(), translate.clone()], [translate, sum]] {
                    let (_, picked) = choose(&signatures, &input(&narrow)).unwrap();
                    assert_eq!(picked.argument_types[known], narrow);
                    assert_eq!(picked.return_type, wide);
                    let ResolveError::AmbiguousSignature {
                        arguments,
                        candidates,
                    } = choose(&signatures, &input(&wide)).unwrap_err()
                    else {
                        panic!("expected competing shift and interval sum")
                    };
                    assert_eq!(arguments[known], full);
                    assert_eq!(arguments[1 - known], "unknown");
                    assert_eq!(candidates.len(), 2);
                    assert!(candidates.contains(&format!("({full}, {full}) -> {full}")));
                    assert!(candidates.contains(&if reverse {
                        format!("({full}, date) -> date")
                    } else {
                        format!("(date, {full}) -> date")
                    }));
                }
            }
        }
    }

    #[test]
    fn temporal_domains_and_shared_precision_survive_coercion() {
        use novarocks_scalar_types::TemporalPrecision as P;
        for (plain, zoned, target) in [
            (
                TemporalType::Time(P::PICOSECONDS),
                TemporalType::TimeWithTimeZone(P::DEFAULT),
                TypeSpec::TimeWithTimeZone("p"),
            ),
            (
                TemporalType::Timestamp(P::PICOSECONDS),
                TemporalType::TimestampWithTimeZone(P::DEFAULT),
                TypeSpec::TimestampWithTimeZone("p"),
            ),
        ] {
            let expected = timestamp(plain.common_type(zoned).unwrap());
            let signature = Signature::new(vec![target.clone(), target.clone()], target);
            let (_, bound) = choose(&[signature], &[timestamp(plain), timestamp(zoned)]).unwrap();
            assert_eq!(bound.argument_types, [expected.clone(), expected.clone()]);
            assert_eq!(bound.return_type, expected);
        }
        let stamp = TypeSpec::Timestamp("p");
        let difference = Signature::new(vec![stamp.clone(), stamp.clone()], stamp);
        let date = FunctionValueType::new(DataType::Date32, false);
        let (_, bound) = choose(&[difference], &[date.clone(), date]).unwrap();
        assert_eq!(
            bound.return_type.value_type().temporal(),
            Some(TemporalType::Timestamp(P::WHOLE_SECONDS))
        );
        let time = Signature::new(vec![TypeSpec::Time("p")], TypeSpec::Time("p"));
        assert!(choose(&[time], &[FunctionValueType::new(DataType::Int64, false)]).is_err());
    }

    #[test]
    fn unknown_fact_follows_function_kind_and_the_selected_null_position() {
        use crate::FunctionKind;
        use novarocks_scalar_types::FunctionNullBehavior;
        let args = [
            FunctionValueType::new(DataType::Int32, false),
            FunctionValueType::new(DataType::Null, true),
        ];
        let types = ScalarTypes::from_values(&args);
        let control = crate::binding_test_control();
        value_resolution_scope(control, |work| {
            assert!(returns_null_on_unknown(
                FunctionKind::Scalar,
                &FunctionNullBehavior::Strict,
                types,
                work
            )?);
            assert!(!returns_null_on_unknown(
                FunctionKind::Scalar,
                &FunctionNullBehavior::StrictPositions(Box::new([0])),
                types,
                work
            )?);
            assert!(!returns_null_on_unknown(
                FunctionKind::Scalar,
                &FunctionNullBehavior::CalledOnNull,
                types,
                work
            )?);
            assert!(returns_null_on_unknown(
                FunctionKind::Window,
                &FunctionNullBehavior::CalledOnNull,
                types,
                work
            )?);
            Ok(())
        })
        .unwrap();
    }

    fn character(kind: CharacterKind, width: u32, nullable: bool) -> FunctionValueType {
        let storage = ValueTypeStorageLifetime::pure();
        let value = ValueTypeRef::try_new(
            ValueKind::BoundedCharacter(CharacterType::new(kind, width).unwrap()),
            nullable,
            storage.clone(),
        )
        .unwrap();
        let layout = ValueLayout::try_new(&DataType::Utf8View, storage).unwrap();
        FunctionValueType::try_from_value(value, layout).unwrap()
    }

    #[test]
    fn character_width_recipe_replays_the_exact_bounded_or_unbounded_result() {
        let kind = CharacterKind::Varchar;
        let signature = Signature::new(
            vec![TypeSpec::Character(kind, CharacterWidth::Argument("x"))],
            TypeSpec::Character(kind, CharacterWidth::UrlEncode("x")),
        );
        let candidates = [
            (
                character(kind, 3, false),
                character(kind, 36, true),
                character(kind, 35, true),
            ),
            (
                character(kind, CharacterType::MAX_VARCHAR_LENGTH, false),
                FunctionValueType::new(DataType::Utf8View, true),
                character(kind, CharacterType::MAX_VARCHAR_LENGTH, true),
            ),
            (
                FunctionValueType::new(DataType::Utf8, false),
                FunctionValueType::new(DataType::Utf8View, true),
                character(kind, 36, true),
            ),
        ];
        let unknown_text = FunctionValueType::try_from_value(
            character(kind, 0, true).value_type().clone(),
            ValueLayout::try_new(&DataType::Utf8View, ValueTypeStorageLifetime::pure()).unwrap(),
        )
        .unwrap();
        for (input, expected, wrong_width) in candidates.into_iter().chain([(
            FunctionValueType::new(DataType::Null, true),
            unknown_text.clone(),
            FunctionValueType::new(DataType::Utf8View, true),
        )]) {
            value_resolution_scope(crate::binding_test_control(), |work| {
                let unknown = input.data_type() == &DataType::Null;
                let argument = if unknown {
                    unknown_text.clone()
                } else {
                    input.clone()
                };
                let inputs = [input];
                let decision = value_signature_decision_in_pass(
                    &signature,
                    ScalarTypes::from_values(&inputs),
                    if unknown {
                        MatchPass::Coercion
                    } else {
                        MatchPass::Generic
                    },
                    work,
                )?
                .expect("VARCHAR width is admitted");
                assert_eq!(decision.argument_types, [argument]);
                let recipe = decision.result_recipe(true);
                assert_eq!(decision.diagnostic_return_type(), expected);
                assert!(
                    recipe
                        .matches_value_observed(expected.typed_binding().borrowed(), work)
                        .map_err(binding_to_resolution)?
                );
                assert!(
                    !recipe
                        .matches_value_observed(wrong_width.typed_binding().borrowed(), work)
                        .map_err(binding_to_resolution)?
                );
                Ok(())
            })
            .unwrap();
        }
    }

    #[test]
    fn character_width_variables_follow_the_selected_kind_and_target() {
        let varchar = |width| TypeSpec::Character(CharacterKind::Varchar, width);
        let fixed = |width| TypeSpec::Character(CharacterKind::Char, width);
        let x = CharacterWidth::Argument("x");
        let y = CharacterWidth::Argument("y");
        let substring = Signature::new(vec![fixed(x)], varchar(x));
        let encode = Signature::new(vec![varchar(x)], varchar(x));
        let codepoint = Signature::new(vec![varchar(CharacterWidth::Fixed(1))], TypeSpec::Int32);
        let concat = Signature::new(
            vec![fixed(x), fixed(y)],
            fixed(CharacterWidth::Sum("x", "y")),
        );
        let replace = Signature::new(
            vec![varchar(x), varchar(y)],
            varchar(CharacterWidth::Replace {
                source: "x",
                replacement: "y",
            }),
        );
        let make_char = |width| character(CharacterKind::Char, width, false);
        let make_varchar = |width| character(CharacterKind::Varchar, width, false);
        value_resolution_scope(crate::binding_test_control(), |work| {
            for (signature, inputs, pass, expected) in [
                (
                    &substring,
                    vec![make_char(3)],
                    MatchPass::Generic,
                    Some((CharacterKind::Varchar, 3)),
                ),
                (&substring, vec![make_varchar(3)], MatchPass::Coercion, None),
                (&encode, vec![make_char(3)], MatchPass::Generic, None),
                (
                    &encode,
                    vec![make_char(3)],
                    MatchPass::Coercion,
                    Some((CharacterKind::Varchar, 3)),
                ),
                (
                    &concat,
                    vec![make_char(2), make_char(3)],
                    MatchPass::Generic,
                    Some((CharacterKind::Char, 5)),
                ),
                (
                    &replace,
                    vec![make_varchar(3), make_varchar(2)],
                    MatchPass::Generic,
                    Some((CharacterKind::Varchar, 11)),
                ),
            ] {
                let decision = value_signature_decision_in_pass(
                    signature,
                    ScalarTypes::from_values(&inputs),
                    pass,
                    work,
                )?;
                assert_eq!(
                    decision.map(|decision| decision.diagnostic_return_type()),
                    expected.map(|(kind, width)| character(kind, width, true))
                );
            }
            for (input, expected) in [
                (make_varchar(0), true),
                (make_varchar(2), false),
                (FunctionValueType::new(DataType::Utf8, false), false),
            ] {
                let inputs = [input];
                let decision = value_signature_decision_in_pass(
                    &codepoint,
                    ScalarTypes::from_values(&inputs),
                    MatchPass::Coercion,
                    work,
                )?;
                assert_eq!(decision.is_some(), expected);
            }
            Ok(())
        })
        .unwrap();
    }

    #[test]
    fn unknown_ties_require_the_same_result_and_original_strict_receipts() {
        let unknown = [FunctionValueType::new(DataType::Null, true)];
        let arguments = ScalarTypes::from_values(&unknown);
        let control = crate::binding_test_control();
        let binary = Signature::new(vec![TypeSpec::Binary], TypeSpec::Int64);
        let varchar = Signature::new(vec![TypeSpec::Utf8], TypeSpec::Int64);
        let other_result = Signature::new(vec![TypeSpec::Utf8], TypeSpec::Int32);

        let resolve = |signatures: [&Signature; 2], strict: &dyn Fn(&str) -> bool| {
            let ordered = signatures.map(Signature::canonical);
            let candidates = std::array::from_fn::<_, 2, _>(|index| OverloadCandidate {
                index,
                signature: signatures[index],
                canonical: &ordered[index],
                returns_null_on_unknown: strict(&ordered[index]),
                result_type: None,
            });
            value_resolution_scope(control, |work| {
                select_overload_observed(&candidates, arguments, work)
            })
            .map(|(_, winner)| winner)
        };
        let winner = resolve([&binary, &varchar], &|_| true).unwrap();
        let reversed = resolve([&varchar, &binary], &|_| true).unwrap();
        assert_eq!(winner.return_type.data_type(), &DataType::Int64);
        assert_eq!(winner.argument_types, reversed.argument_types);
        assert!(matches!(
            resolve([&binary, &varchar], &|signature| signature
                == binary.canonical()),
            Err(ResolveError::AmbiguousSignature { candidates, .. }) if candidates.len() == 2
        ));
        assert!(matches!(
            resolve([&binary, &other_result], &|_| true),
            Err(ResolveError::AmbiguousSignature { candidates, .. }) if candidates.len() == 2
        ));
    }
}
