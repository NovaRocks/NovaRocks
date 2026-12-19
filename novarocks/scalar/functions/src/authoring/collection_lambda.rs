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
//! Trino collection lambdas: contextual parameters and exact overload ownership.

mod reduce;
pub(crate) use reduce::refine_state;
use std::sync::Arc;

use arrow_schema::{DataType, FieldRef, Fields};
use novarocks_scalar_types::{
    ArgumentControl, ArrayCommonTypeFailure, BorrowedTypedValueBinding, CallEffects,
    CallProofScope, CompileCheckpoints, CompilePhase, EvaluationDemand, FunctionEffectDeclaration,
    FunctionId, FunctionInstanceState, FunctionIntrinsicRowError, FunctionNullBehavior,
    FunctionOverloadId, FunctionParameterTypes, FunctionValueType, KeyRelation, ObservableEffects,
    PureCompileControl, ValueConstructionFailure, ValueConstructionRequest, ValueKind, ValueLayout,
    ValueLogicalType, ValueTypeRef, ValueTypeStorageLifetime,
};

use crate::binding_control;
use crate::kernel_control::{compile_failure, invalid};
use crate::{
    CallEffectInput, CheckedCallEffectInput, CheckedOwnerFailure, EngineFunctionCatalogBuilder,
    FunctionArgument, FunctionArgumentType, FunctionBindingDeclaration, FunctionBindingError,
    FunctionBindingRequest, FunctionBindingResolver, FunctionBindingResolverOwner,
    FunctionBindingSelection, FunctionCatalogError, FunctionDefinition, FunctionEffectOwner,
    FunctionEffectOwnerError, FunctionFailureBehavior, FunctionKind, FunctionOverloadDeclaration,
    FunctionResultType, FunctionSemantics, FunctionVisibility, FunctionVolatility,
    HigherOrderBindingShape, HigherOrderCallContract, KernelFailure, LambdaBodyContracts,
    PreparedHigherOrderKernel, PureFunctionMetadataOwner, PureHigherOrderImplementation,
    PureImplementationDeclaration, PureImplementationId, PureKernelAbi,
};

#[derive(Clone, Copy)]
pub enum ResultShape {
    Collection,
    Match,
    FirstMatch,
    Reduce,
    Zip,
    MapZip,
    ListOfBody,
    MapKeyOfBody,
    MapValueOfBody,
}

#[derive(Clone)]
pub struct CollectionLambdaSignature {
    function: FunctionId,
    overload: FunctionOverloadId,
    name: &'static str,
    map: bool,
    arity: usize,
    arguments: &'static str,
    result: &'static str,
    fixed_body: Option<FixedBody>,
    result_shape: ResultShape,
}

#[derive(Clone, Copy)]
pub enum FixedBody {
    Boolean,
    Integer,
}

impl FixedBody {
    fn carrier(self) -> DataType {
        match self {
            Self::Boolean => DataType::Boolean,
            Self::Integer => DataType::Int32,
        }
    }
}

impl CollectionLambdaSignature {
    pub const fn name(&self) -> &'static str {
        self.name
    }

    pub const fn arity(&self) -> usize {
        self.arity
    }

    pub fn accepts_collection(&self, source: &FunctionValueType) -> bool {
        source.logical_type() == ValueLogicalType::Physical
            && if self.map {
                matches!(source.data_type(), DataType::Map(_, _) | DataType::Null)
            } else {
                matches!(source.data_type(), DataType::List(_) | DataType::Null)
            }
    }

    pub fn new(
        name: &'static str,
        map: bool,
        arity: usize,
        arguments: &'static str,
        result: &'static str,
        fixed_body: Option<FixedBody>,
        result_shape: ResultShape,
    ) -> Result<Self, FunctionCatalogError> {
        let valid_inputs = match result_shape {
            ResultShape::Reduce => !map && arity == 2 && fixed_body.is_none(),
            ResultShape::Zip => !map && arity == 2,
            ResultShape::MapZip => map && arity == 3,
            ResultShape::FirstMatch => !map && arity == 1,
            _ if map => arity == 2,
            _ => matches!(arity, 1 | 2),
        };
        if !valid_inputs {
            return Err(FunctionCatalogError::InvalidStableIdentity {
                subject: "collection lambda input shape",
                value: arguments.into(),
            });
        }
        let function = crate::authoring::registration::function_identity(name)?;
        let overload = crate::authoring::registration::overload_identity(
            name,
            &format!("{arguments}->{result}"),
        )?;
        Ok(Self {
            function,
            overload,
            name,
            map,
            arity,
            arguments,
            result,
            fixed_body,
            result_shape,
        })
    }

    pub fn overload(&self) -> FunctionOverloadId {
        self.overload.clone()
    }

    pub(crate) fn owns_overload(&self, overload: &FunctionOverloadId) -> bool {
        &self.overload == overload
    }
    fn owns_function(&self, function: &FunctionId) -> bool {
        &self.function == function
    }

    pub(crate) fn effects(&self) -> FunctionEffectDeclaration {
        let own_row_error = if matches!(self.fixed_body, Some(FixedBody::Integer))
            || matches!(
                self.result_shape,
                ResultShape::MapKeyOfBody | ResultShape::MapZip
            ) {
            FunctionIntrinsicRowError::MayRaise
        } else {
            FunctionIntrinsicRowError::NoRowError
        };
        FunctionEffectDeclaration {
            value_stability: FunctionVolatility::Immutable,
            own_row_error,
            failure_behavior: FunctionFailureBehavior::Propagate,
            null_behavior: FunctionNullBehavior::ControlDefined,
            argument_control: ArgumentControl::HigherOrder {
                layout: if matches!(self.result_shape, ResultShape::Reduce) {
                    novarocks_scalar_types::HigherOrderLayout {
                        strict_inputs: 1,
                        first_body: 2,
                        first_demand: EvaluationDemand::Value,
                        second_demand: Some(EvaluationDemand::Value),
                    }
                } else {
                    novarocks_scalar_types::HigherOrderLayout::strict_single(
                        self.input_count() as u32,
                        EvaluationDemand::Value,
                    )
                },
            },
            instance_state: FunctionInstanceState::None,
            observable_effects: ObservableEffects::NONE,
            environment_dependencies: Box::new([]),
        }
    }

    pub(crate) fn declaration(&self) -> FunctionOverloadDeclaration {
        let effects = self.effects();
        FunctionOverloadDeclaration {
            identity: self.overload(),
            argument_pattern: self.arguments.into(),
            result_pattern: self.result.into(),
            semantics: FunctionSemantics::from_effects(&effects),
            effects: Some(effects),
            aggregate: None,
        }
    }

    pub(crate) fn public_signature(&self) -> crate::FunctionPublicSignature {
        let arguments = self
            .arguments
            .strip_prefix('(')
            .and_then(|arguments| arguments.strip_suffix(')'))
            .expect("collection lambda declaration encloses its argument list");
        let mut depth = 0;
        let mut display = String::with_capacity(arguments.len() + self.input_count());
        for c in arguments.chars() {
            display.push(c);
            match c {
                '(' => depth += 1,
                ')' => depth -= 1,
                ',' if depth == 0 => display.push(' '),
                _ => {}
            }
        }
        crate::FunctionPublicSignature::new(display, self.result, "")
    }

    pub(crate) fn implementation(
        &self,
    ) -> Result<PureImplementationDeclaration, FunctionCatalogError> {
        Ok(PureImplementationDeclaration {
            overload: self.overload(),
            implementation: PureImplementationId::try_new(format!(
                "builtin.scalar/{}/lambda-selected-v1",
                self.name,
            ))?,
            abi: PureKernelAbi::HigherOrderV1,
        })
    }
}

pub type PrepareCollectionLambda = fn(
    Arc<HigherOrderCallContract>,
    LambdaBodyContracts,
    &dyn PureCompileControl,
) -> Result<Arc<dyn PreparedHigherOrderKernel>, KernelFailure>;

pub fn register(
    builder: &mut EngineFunctionCatalogBuilder,
    signature: CollectionLambdaSignature,
    prepare: PrepareCollectionLambda,
) -> Result<(), FunctionCatalogError> {
    let name = signature.name();
    let prepare = Some(prepare);
    let declaration = FunctionBindingDeclaration::try_new(
        signature.function.clone(),
        FunctionKind::Scalar,
        [signature.declaration()],
    )
    .map_err(|error| FunctionCatalogError::InvalidStableIdentity {
        subject: "collection lambda binding declaration",
        value: error.to_string().into(),
    })?
    .with_public_signatures([(signature.overload(), vec![signature.public_signature()])])
    .map_err(|e| super::registration::catalogue_error("collection lambda signatures", e))?;
    let owner = Arc::new(CollectionLambdaOwner {
        implementations: Box::new([signature.implementation()?]),
        signature,
        declaration,
        prepare,
    });
    let definition =
        FunctionDefinition::try_new_pure_higher_order(name, FunctionVisibility::Public, owner)
            .map_err(|error| FunctionCatalogError::InvalidStableIdentity {
                subject: "builtin collection lambda pure owner",
                value: error.to_string().into(),
            })?;
    builder.register(definition)
}

type BoundLambdaArguments<'a> = (
    &'a [FunctionArgument],
    &'a FunctionParameterTypes,
    &'a FunctionValueType,
);

fn value_type(argument: &FunctionArgument) -> Result<&FunctionValueType, FunctionBindingError> {
    match argument {
        FunctionArgument::Value { value_type, .. } => Ok(value_type),
        _ => Err(FunctionBindingError::NoMatchingOverload),
    }
}

fn child(
    source: &FunctionValueType,
    ordinal: usize,
    work: &mut CompileCheckpoints<'_>,
) -> Result<FunctionValueType, FunctionBindingError> {
    source
        .child_at_with_construction(
            ordinal,
            ValueTypeStorageLifetime::pure(),
            Some(&mut |r| observe_construction(r, work)),
        )
        .map_err(construction_error)?
        .ok_or(FunctionBindingError::NoMatchingOverload)
}

fn nullable(
    value: &FunctionValueType,
    work: &mut CompileCheckpoints<'_>,
) -> Result<FunctionValueType, FunctionBindingError> {
    value
        .with_nullable_with_construction(
            true,
            ValueTypeStorageLifetime::pure(),
            Some(&mut |r| observe_construction(r, work)),
        )
        .map_err(construction_error)
}

impl CollectionLambdaSignature {
    fn input_count(&self) -> usize {
        match self.result_shape {
            ResultShape::Zip | ResultShape::MapZip | ResultShape::Reduce => 2,
            _ => 1,
        }
    }

    fn argument_facts<'a>(
        &self,
        request: FunctionBindingRequest<'a>,
    ) -> Result<BoundLambdaArguments<'a>, FunctionBindingError> {
        let [
            inputs @ ..,
            FunctionArgument::Lambda {
                parameter_types,
                result_type,
            },
        ] = request.arguments
        else {
            return Err(FunctionBindingError::NoMatchingOverload);
        };
        if request.logical_argument_count != inputs.len() + 1
            || inputs.len() != self.input_count()
            || parameter_types.len() != self.arity
        {
            return Err(FunctionBindingError::NoMatchingOverload);
        }
        for input in inputs {
            if !self.accepts_collection(value_type(input)?) {
                return Err(FunctionBindingError::NoMatchingOverload);
            }
        }
        Ok((inputs, parameter_types, result_type))
    }

    pub(crate) fn begin(
        &self,
        ordinary: &[FunctionArgument],
        lambda_ordinal: usize,
        lambda_arities: &[usize],
        control: &dyn PureCompileControl,
    ) -> Result<HigherOrderBindingShape, FunctionBindingError> {
        binding_control::scope(control, |work| {
            work.step()?;
            if ordinary.len() != self.input_count()
                || lambda_ordinal != ordinary.len()
                || if matches!(self.result_shape, ResultShape::Reduce) {
                    lambda_arities != [2, 1]
                } else {
                    lambda_arities != [self.arity]
                }
            {
                return Err(FunctionBindingError::NoMatchingOverload);
            }
            let collection_targets = self.targets(ordinary, work)?;
            let first = child(&collection_targets[0], 0, work)?;
            let mut result_parameters = None;
            let parameter_types = match self.result_shape {
                ResultShape::Reduce => {
                    let state = &collection_targets[1];
                    result_parameters = Some([state.clone_observed(|| work.step())?].into());
                    [state.clone_observed(|| work.step())?, first].into()
                }
                ResultShape::Zip => [
                    nullable(&first, work)?,
                    nullable(&child(&collection_targets[1], 0, work)?, work)?,
                ]
                .into(),
                ResultShape::MapZip => [
                    first,
                    nullable(&child(&collection_targets[0], 1, work)?, work)?,
                    nullable(&child(&collection_targets[1], 1, work)?, work)?,
                ]
                .into(),
                _ if self.map => [first, child(&collection_targets[0], 1, work)?].into(),
                _ if self.arity == 2 => [first.clone_observed(|| work.step())?, first].into(),
                _ => [first].into(),
            };
            Ok(HigherOrderBindingShape {
                overload: self.overload(),
                collection_targets,
                parameter_types,
                result_parameters,
            })
        })
    }

    fn targets(
        &self,
        inputs: &[FunctionArgument],
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<Box<[FunctionValueType]>, FunctionBindingError> {
        if matches!(self.result_shape, ResultShape::Reduce) {
            let [array, seed] = inputs else {
                return Err(FunctionBindingError::NoMatchingOverload);
            };
            let array = value_type(array)?;
            if !self.accepts_collection(array) {
                return Err(FunctionBindingError::NoMatchingOverload);
            }
            return Ok(Box::new([
                self.collection_target(array, work)?,
                value_type(seed)?.clone_observed(|| work.step())?,
            ]));
        }
        let mut targets = inputs
            .iter()
            .map(|arg| {
                let source = value_type(arg)?;
                if !self.accepts_collection(source) {
                    return Err(FunctionBindingError::NoMatchingOverload);
                }
                self.collection_target(source, work)
            })
            .collect::<Result<Vec<_>, _>>()?;
        if matches!(self.result_shape, ResultShape::MapZip) {
            let left = child(&targets[0], 0, work)?;
            let right = child(&targets[1], 0, work)?;
            let key = novarocks_scalar_types::trino_common_type_with_construction(
                &left,
                &right,
                ValueTypeStorageLifetime::pure(),
                Some(&mut |r| observe_construction(r, work)),
            )
            .map_err(construction_error)?
            .ok_or(FunctionBindingError::NoMatchingOverload)?;
            let key = key
                .with_nullable_with_construction(
                    false,
                    ValueTypeStorageLifetime::pure(),
                    Some(&mut |r| observe_construction(r, work)),
                )
                .map_err(construction_error)?;
            for target in &mut targets {
                let fields = MapFields::from_carrier(target.data_type())
                    .ok_or(FunctionBindingError::NoMatchingOverload)?;
                *target = make_map_type(
                    &key,
                    &child(target, 1, work)?,
                    target.nullable(),
                    fields,
                    work,
                )?;
            }
        }
        Ok(targets.into_boxed_slice())
    }

    fn collection_target(
        &self,
        source: &FunctionValueType,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<FunctionValueType, FunctionBindingError> {
        if source.data_type() != &DataType::Null {
            return Ok(source.clone_observed(|| work.step())?);
        }
        let unknown = FunctionValueType::new(DataType::Null, true);
        if self.map {
            make_map_type(
                &FunctionValueType::new(DataType::Null, false),
                &unknown,
                true,
                MapFields::CANONICAL,
                work,
            )
        } else {
            make_list_type(&unknown, true, work)
        }
    }

    pub(crate) fn resolve(
        &self,
        request: FunctionBindingRequest<'_>,
        installed: bool,
        control: &dyn PureCompileControl,
    ) -> Result<FunctionBindingSelection, FunctionBindingError> {
        if installed {
            self.select(request, control)
        } else {
            // Keep the staging rejection until this owner has its actual ABI.
            control.checkpoint(CompilePhase::FunctionSpecialization, 1)?;
            self.argument_facts(request)?;
            Err(FunctionBindingError::UnavailableImplementation(
                self.overload(),
            ))
        }
    }

    pub(crate) fn select(
        &self,
        request: FunctionBindingRequest<'_>,
        control: &dyn PureCompileControl,
    ) -> Result<FunctionBindingSelection, FunctionBindingError> {
        binding_control::scope(control, |work| {
            if matches!(self.result_shape, ResultShape::Reduce) {
                return self.select_reduce(request, work);
            }
            let (inputs, parameters, body) = self.argument_facts(request)?;
            let targets = self.targets(inputs, work)?;
            let sources = targets.iter().collect::<Vec<_>>();
            self.validate_arguments(&sources, parameters, body, work)?;
            let result =
                self.result_type(sources[0], sources.iter().any(|s| s.nullable()), body, work)?;
            let mut arguments = targets
                .into_vec()
                .into_iter()
                .map(FunctionArgumentType::Value)
                .collect::<Vec<_>>();
            arguments.push(FunctionArgumentType::Lambda {
                parameter_types: parameters.clone(),
                result_type: body.clone_observed(|| work.step())?,
            });
            let selected = FunctionBindingSelection {
                overload: self.overload(),
                argument_types: arguments.into(),
                result_type: FunctionResultType::Scalar(result),
                aggregate: None,
            };
            Ok(selected)
        })
    }

    fn validate_arguments(
        &self,
        sources: &[&FunctionValueType],
        parameters: &FunctionParameterTypes,
        body: &FunctionValueType,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<(), FunctionBindingError> {
        let mut observe = || work.step().map_err(FunctionBindingError::from);
        for (ordinal, parameter) in parameters.iter().enumerate() {
            let (input, field, padded) = match self.result_shape {
                ResultShape::Zip => (ordinal, 0, true),
                ResultShape::MapZip if ordinal > 0 => (ordinal - 1, 1, true),
                _ => (0, if self.map { ordinal } else { 0 }, false),
            };
            let expected = required_child(sources[input].typed_binding().borrowed(), field)?;
            let actual = parameter.typed_binding().borrowed();
            let same = if padded {
                parameter.nullable()
                    && expected.same_physical_binding_ignoring_root_nullability_observed(
                        actual,
                        &mut observe,
                    )?
            } else {
                expected.exactly_equals_observed(actual, &mut observe)?
            };
            if !same {
                return Err(FunctionBindingError::NoMatchingOverload);
            }
        }
        if matches!(self.result_shape, ResultShape::MapZip) {
            let key = &parameters[0];
            if !required_child(sources[1].typed_binding().borrowed(), 0)?
                .exactly_equals_observed(key.typed_binding().borrowed(), &mut observe)?
            {
                return Err(FunctionBindingError::NoMatchingOverload);
            }
            if key.data_type() != &DataType::Null
                && KeyRelation::Equal
                    .validate_collection_key_observed(key.value_type(), |_| work.step())?
                    .is_err()
            {
                return Err(FunctionBindingError::UnavailableImplementation(
                    self.overload(),
                ));
            }
        }
        if let Some(fixed) = self.fixed_body
            && (body.logical_type() != ValueLogicalType::Physical
                || *body.data_type() != fixed.carrier())
        {
            return Err(FunctionBindingError::NoMatchingOverload);
        }
        if matches!(self.result_shape, ResultShape::MapKeyOfBody)
            && body.data_type() != &DataType::Null
            && KeyRelation::Identical
                .validate_type_observed(body.value_type(), |_| work.step())?
                .is_err()
        {
            return Err(FunctionBindingError::UnavailableImplementation(
                self.overload(),
            ));
        }
        Ok(())
    }

    fn result_type(
        &self,
        source: &FunctionValueType,
        nullable_inputs: bool,
        body: &FunctionValueType,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<FunctionValueType, FunctionBindingError> {
        let output = match self.result_shape {
            ResultShape::Reduce => return Err(binding_error("reduce requires a result lambda")),
            ResultShape::Collection => source.clone_observed(|| work.step())?,
            ResultShape::Match => {
                FunctionValueType::new(DataType::Boolean, nullable_inputs || body.nullable())
            }
            ResultShape::FirstMatch => nullable(&child(source, 0, work)?, work)?,
            ResultShape::ListOfBody | ResultShape::Zip => {
                make_list_type(body, nullable_inputs, work)?
            }
            ResultShape::MapKeyOfBody | ResultShape::MapValueOfBody | ResultShape::MapZip => {
                let replace_key = matches!(self.result_shape, ResultShape::MapKeyOfBody);
                let original = MapFields::from_carrier(source.data_type())
                    .ok_or(FunctionBindingError::NoMatchingOverload)?;
                let keep_ordinal = usize::from(replace_key);
                let storage = ValueTypeStorageLifetime::pure();
                let mut observe = |request| observe_construction(request, work);
                let kept = source
                    .child_at_with_construction(keep_ordinal, storage.clone(), Some(&mut observe))
                    .map_err(construction_error)?
                    .ok_or_else(|| binding_error("collection lambda Map has no declared child"))?;
                if replace_key {
                    let key = body
                        .with_nullable_with_construction(false, storage, Some(&mut observe))
                        .map_err(construction_error)?;
                    make_map_type(
                        &key,
                        &kept,
                        nullable_inputs,
                        original.with_sorted(false),
                        work,
                    )?
                } else {
                    make_map_type(
                        &kept,
                        body,
                        nullable_inputs,
                        original.with_sorted(
                            original.sorted && !matches!(self.result_shape, ResultShape::MapZip),
                        ),
                        work,
                    )?
                }
            }
        };
        Ok(output)
    }

    pub(crate) fn validate_selected(
        &self,
        selected: &FunctionBindingSelection,
        request: FunctionBindingRequest<'_>,
        control: &dyn PureCompileControl,
    ) -> Result<(), FunctionBindingError> {
        binding_control::scope(control, |work| {
            if !self.owns_overload(&selected.overload) {
                return Err(FunctionBindingError::UnknownOverload(
                    selected.overload.clone(),
                ));
            }
            if matches!(self.result_shape, ResultShape::Reduce) {
                return self.validate_reduce(selected, request, work);
            }
            let (inputs, parameters, body) = self.argument_facts(request)?;
            let sources = inputs
                .iter()
                .map(value_type)
                .collect::<Result<Vec<_>, _>>()?;
            self.validate_arguments(&sources, parameters, body, work)?;
            let [
                selected_inputs @ ..,
                FunctionArgumentType::Lambda {
                    parameter_types: selected_parameters,
                    result_type: selected_body,
                },
            ] = selected.argument_types.as_ref()
            else {
                return Err(binding_error(
                    "selected collection lambda has different argument channels",
                ));
            };
            let mut observe = || work.step().map_err(FunctionBindingError::from);
            if selected.aggregate.is_some()
                || selected_parameters.len() != parameters.len()
                || selected_inputs.len() != sources.len()
                || !selected_body.exactly_equals_checked_observed(body, &mut observe)?
            {
                return Err(binding_error(
                    "selected collection lambda has different argument types",
                ));
            }
            for (selected, source) in selected_inputs.iter().zip(&sources) {
                let FunctionArgumentType::Value(target) = selected else {
                    return Err(FunctionBindingError::NoMatchingOverload);
                };
                if !target.exactly_equals_checked_observed(source, &mut observe)? {
                    return Err(binding_error(
                        "selected collection lambda has a different input",
                    ));
                }
            }
            for (selected, source) in selected_parameters.iter().zip(parameters.iter()) {
                if !selected.exactly_equals_checked_observed(source, &mut observe)? {
                    return Err(binding_error(
                        "selected collection lambda has different parameter types",
                    ));
                }
            }
            let FunctionResultType::Scalar(output) = &selected.result_type else {
                return Err(binding_error(
                    "selected collection lambda has a relation result",
                ));
            };
            if !self.matches_result(
                sources[0],
                sources.iter().any(|s| s.nullable()),
                body,
                output,
                work,
            )? {
                return Err(binding_error(
                    "selected collection lambda has a different result type",
                ));
            }
            Ok(())
        })
    }

    // The original frozen author borrows existing fields and children. It
    // needs no new schema allocation or substitute creator to prove them.
    fn matches_result(
        &self,
        source: &FunctionValueType,
        nullable_inputs: bool,
        body: &FunctionValueType,
        output: &FunctionValueType,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<bool, FunctionBindingError> {
        let mut observe = || work.step().map_err(FunctionBindingError::from);
        if !matches!(self.result_shape, ResultShape::FirstMatch)
            && output.logical_type() != ValueLogicalType::Physical
        {
            return Ok(false);
        }
        let source_view = source.typed_binding().borrowed();
        let body_view = body.typed_binding().borrowed();
        let output_view = output.typed_binding().borrowed();
        match self.result_shape {
            ResultShape::Reduce => return Ok(false),
            ResultShape::Collection => output_view.exactly_equals_observed(source_view, observe),
            ResultShape::Match => {
                observe()?;
                Ok(output.data_type() == &DataType::Boolean
                    && output.nullable() == (nullable_inputs || body.nullable()))
            }
            ResultShape::FirstMatch => Ok(output.nullable()
                && required_child(source_view, 0)?
                    .same_physical_binding_ignoring_root_nullability_observed(
                        output_view,
                        observe,
                    )?),
            ResultShape::ListOfBody | ResultShape::Zip => {
                let DataType::List(item) = output.data_type() else {
                    return Ok(false);
                };
                observe()?;
                Ok(output.nullable() == nullable_inputs
                    && item.name() == "item"
                    && required_child(output_view, 0)?
                        .exactly_equals_observed(body_view, observe)?)
            }
            ResultShape::MapKeyOfBody | ResultShape::MapValueOfBody | ResultShape::MapZip => {
                let replace_key = matches!(self.result_shape, ResultShape::MapKeyOfBody);
                let Some(source_fields) = MapFields::from_carrier(source.data_type()) else {
                    return Ok(false);
                };
                let Some(output_fields) = MapFields::from_carrier(output.data_type()) else {
                    return Ok(false);
                };
                observe()?;
                if output.nullable() != nullable_inputs
                    || output_fields
                        != source_fields.with_sorted(
                            matches!(self.result_shape, ResultShape::MapValueOfBody)
                                && source_fields.sorted,
                        )
                {
                    return Ok(false);
                }
                let changed = usize::from(!replace_key);
                let kept = usize::from(replace_key);
                if !required_child(output_view, kept)?
                    .exactly_equals_observed(required_child(source_view, kept)?, &mut observe)?
                {
                    return Ok(false);
                }
                let result = required_child(output_view, changed)?;
                if replace_key {
                    result.same_physical_binding_ignoring_root_nullability_observed(
                        body_view, observe,
                    )
                } else {
                    result.exactly_equals_observed(body_view, observe)
                }
            }
        }
    }

    pub(crate) fn refine(
        &self,
        input: CallEffectInput<'_>,
        control: &dyn PureCompileControl,
        validate: impl FnOnce() -> Result<(), FunctionBindingError>,
    ) -> Result<CallEffects, FunctionEffectOwnerError<FunctionBindingError>> {
        let result = binding_control::scope(control, |work| {
            work.step()?;
            if !self.owns_function(input.function_id)
                || !self.owns_overload(&input.selected.overload)
                || input.kind != FunctionKind::Scalar
            {
                return Err(FunctionBindingError::UnknownFunction);
            }
            if !input.environment.is_empty()
                || (!matches!(input.proof_scope, CallProofScope::Unconditional)
                    && input.proof_scope != input.context.proof_scope())
            {
                return Err(binding_error(
                    "collection lambda requires its exact proof scope and empty environment",
                ));
            }
            work.flush()?;
            validate()?;
            let base = self.effects();
            Ok(CallEffects {
                value_stability: base.value_stability,
                own_row_error: base.own_row_error,
                failure_behavior: base.failure_behavior,
                null_behavior: base.null_behavior,
                argument_control: base.argument_control,
                instance_state: base.instance_state,
                observable_effects: base.observable_effects,
                environment: Box::new([]),
                proof_scope: input.proof_scope,
            })
        });
        result.map_err(effect_binding_error)
    }

    pub(crate) fn prepare_exact(
        &self,
        prepare: Option<PrepareCollectionLambda>,
        input: CallEffectInput<'_>,
        contract: Arc<HigherOrderCallContract>,
        body: LambdaBodyContracts,
        control: &dyn PureCompileControl,
        validate: impl FnOnce() -> Result<(), FunctionBindingError>,
    ) -> Result<Arc<dyn PreparedHigherOrderKernel>, KernelFailure> {
        control
            .checkpoint(CompilePhase::FunctionSpecialization, 1)
            .map_err(compile_failure)?;
        let call = contract.call();
        if !self.owns_function(input.function_id)
            || !self.owns_overload(&input.selected.overload)
            || input.kind != FunctionKind::Scalar
            || call.function_id() != input.function_id
            || !std::ptr::eq(call.selected(), input.selected)
            || call.context() != input.context
            || call.decimal_overflow_policy() != input.decimal_overflow_policy
            || call.effects().argument_control != self.effects().argument_control
            || call.effects().null_behavior != FunctionNullBehavior::ControlDefined
            || body.iter().any(|item| !Arc::ptr_eq(item.call(), &contract))
        {
            return Err(invalid(
                "collection lambda preparation differs from its exact checked call",
            ));
        }
        validate().map_err(|error| match error {
            FunctionBindingError::Control(error) => compile_failure(error),
            _ => invalid("collection lambda preparation has a stale selected binding"),
        })?;
        let prepare =
            prepare.ok_or_else(|| invalid("collection lambda kernel is not installed"))?;
        prepare(contract, body, control)
    }
}

struct CollectionLambdaOwner {
    signature: CollectionLambdaSignature,
    declaration: FunctionBindingDeclaration,
    implementations: Box<[PureImplementationDeclaration]>,
    prepare: Option<PrepareCollectionLambda>,
}

impl crate::BorrowedBindingResolver for CollectionLambdaOwner {}
impl FunctionBindingResolver for CollectionLambdaOwner {
    fn begin_higher_order_binding(
        &self,
        ordinary: &[FunctionArgument],
        lambda_ordinal: usize,
        lambda_arities: &[usize],
        control: &dyn PureCompileControl,
    ) -> Result<HigherOrderBindingShape, FunctionBindingError> {
        self.signature
            .begin(ordinary, lambda_ordinal, lambda_arities, control)
    }

    fn resolve(
        &self,
        request: FunctionBindingRequest<'_>,
        control: &dyn PureCompileControl,
    ) -> Result<FunctionBindingSelection, FunctionBindingError> {
        self.signature
            .resolve(request, self.prepare.is_some(), control)
    }

    fn select_at_overload_observed(
        &self,
        overload: &FunctionOverloadId,
        request: FunctionBindingRequest<'_>,
        control: &dyn PureCompileControl,
    ) -> Result<FunctionBindingSelection, FunctionBindingError> {
        control.checkpoint(CompilePhase::FunctionSpecialization, 1)?;
        if !self.signature.owns_overload(overload) {
            return Err(FunctionBindingError::UnknownOverload(overload.clone()));
        }
        self.signature.select(request, control)
    }

    fn validate_selected(
        &self,
        selected: &FunctionBindingSelection,
        request: FunctionBindingRequest<'_>,
        control: &dyn PureCompileControl,
    ) -> Result<(), FunctionBindingError> {
        self.signature.validate_selected(selected, request, control)
    }
}

impl PureFunctionMetadataOwner for CollectionLambdaOwner {
    fn binding_declaration(&self) -> &FunctionBindingDeclaration {
        &self.declaration
    }

    fn implementation_declarations(&self) -> &[PureImplementationDeclaration] {
        &self.implementations
    }

    fn binding_resolver_owner(self: Arc<Self>) -> FunctionBindingResolverOwner {
        FunctionBindingResolverOwner::borrowed(self)
    }
}

impl FunctionEffectOwner for CollectionLambdaOwner {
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
        self.signature.refine(input, control, || {
            self.validate_selected(input.selected, input.request, control)
        })
    }

    fn validate_and_refine_checked(
        &self,
        input: CallEffectInput<'_>,
        checked: &CheckedCallEffectInput<'_>,
        control: &dyn PureCompileControl,
    ) -> Result<CallEffects, CheckedOwnerFailure<FunctionEffectOwnerError<Self::Error>>> {
        self.signature
            .refine(input, control, || {
                checked.require_binding_author(self, input)
            })
            .map_err(CheckedOwnerFailure::Original)
    }
}

impl PureHigherOrderImplementation for CollectionLambdaOwner {
    fn checked_higher_order_preparation(
        &self,
        overload: &FunctionOverloadId,
    ) -> Option<crate::CheckedPureRoute<crate::CheckedHigherOrderPreparation<Self>>> {
        if !self.signature.owns_overload(overload) {
            return None;
        }
        self.prepare?;
        Some(crate::CheckedPureRoute::new(
            "collection-lambda-profile-v1",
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
        self.signature
            .prepare_exact(self.prepare, input, contract, body, control, || {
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
        self.signature
            .prepare_exact(self.prepare, input, contract, body, control, || {
                checked.require_binding_author(self, input)
            })
            .map_err(CheckedOwnerFailure::Original)
    }
}

fn binding_error(message: &'static str) -> FunctionBindingError {
    FunctionBindingError::InvalidBinding(message.into())
}

fn effect_binding_error(
    error: FunctionBindingError,
) -> FunctionEffectOwnerError<FunctionBindingError> {
    match error {
        FunctionBindingError::Control(error) => FunctionEffectOwnerError::Control(error),
        other => FunctionEffectOwnerError::Owner(other),
    }
}

fn construction_error(
    error: ValueConstructionFailure<FunctionBindingError>,
) -> FunctionBindingError {
    match error {
        ValueConstructionFailure::Observer(error) => error,
        other => FunctionBindingError::InvalidBinding(format!("{other:?}").into()),
    }
}

fn observe_construction(
    request: ValueConstructionRequest,
    work: &mut CompileCheckpoints<'_>,
) -> Result<(), FunctionBindingError> {
    match request {
        ValueConstructionRequest::Work(amount) => {
            for _ in 0..amount {
                work.step()?;
            }
        }
        ValueConstructionRequest::Exact(_) | ValueConstructionRequest::OpaqueUpper(_) => {
            work.step()?
        }
    }
    Ok(())
}

fn make_list_type(
    item: &FunctionValueType,
    nullable: bool,
    work: &mut CompileCheckpoints<'_>,
) -> Result<FunctionValueType, FunctionBindingError> {
    let mut observe = |request| observe_construction(request, work);
    novarocks_scalar_types::list_value_type_with_construction(
        item,
        nullable,
        ValueTypeStorageLifetime::pure(),
        Some(&mut observe),
    )
    .map_err(|error| match error {
        ArrayCommonTypeFailure::Construction(error) => construction_error(error),
        ArrayCommonTypeFailure::Rule(_) => binding_error("invalid collection lambda result List"),
    })
}

#[derive(Clone, Copy, Eq, PartialEq)]
struct MapFields<'a> {
    entries: &'a str,
    key: &'a str,
    value: &'a str,
    sorted: bool,
}

impl<'a> MapFields<'a> {
    const CANONICAL: MapFields<'static> = MapFields {
        entries: "entries",
        key: "key",
        value: "value",
        sorted: false,
    };

    fn from_carrier(data_type: &'a DataType) -> Option<Self> {
        let DataType::Map(entries, sorted) = data_type else {
            return None;
        };
        let DataType::Struct(fields) = entries.data_type() else {
            return None;
        };
        let [key, value] = fields.as_ref() else {
            return None;
        };
        Some(Self {
            entries: entries.name(),
            key: key.name(),
            value: value.name(),
            sorted: *sorted,
        })
    }

    fn with_sorted(self, sorted: bool) -> Self {
        Self { sorted, ..self }
    }
}

fn make_map_type(
    key: &FunctionValueType,
    value: &FunctionValueType,
    nullable: bool,
    fields: MapFields<'_>,
    work: &mut CompileCheckpoints<'_>,
) -> Result<FunctionValueType, FunctionBindingError> {
    use crate::scalar_construction::ScalarConstruction;
    let storage = ValueTypeStorageLifetime::pure();
    let mut observe = |request| observe_construction(request, work);
    let mut creation = ScalarConstruction::new(storage.clone(), Some(&mut observe));
    let key_carrier = creation
        .cloned_data_type(key.data_type())
        .map_err(construction_error)?;
    let value_carrier = creation
        .cloned_data_type(value.data_type())
        .map_err(construction_error)?;
    let children = [
        creation
            .field(fields.key, key_carrier, false)
            .map_err(construction_error)?,
        creation
            .field(fields.value, value_carrier, value.nullable())
            .map_err(construction_error)?,
    ];
    creation
        .array::<FieldRef>(children.len())
        .map_err(construction_error)?;
    creation
        .arc_slice::<FieldRef>(children.len())
        .map_err(construction_error)?;
    let carrier = DataType::Map(
        creation
            .field(
                fields.entries,
                DataType::Struct(Fields::from(Vec::from(children))),
                false,
            )
            .map_err(construction_error)?,
        fields.sorted,
    );
    let layout =
        ValueLayout::try_new_with_construction(&carrier, storage.clone(), creation.observer())
            .map_err(construction_error)?;
    let value = ValueTypeRef::try_new_with_construction(
        ValueKind::Map {
            key: key.value_type().clone(),
            value: value.value_type().clone(),
        },
        nullable,
        storage,
        creation.observer(),
    )
    .map_err(construction_error)?;
    FunctionValueType::try_from_value(value, layout).map_err(Into::into)
}

fn required_child(
    value: BorrowedTypedValueBinding<'_>,
    ordinal: usize,
) -> Result<BorrowedTypedValueBinding<'_>, FunctionBindingError> {
    value
        .child_at(ordinal)
        .ok_or_else(|| binding_error("collection lambda has no declared child"))
}
