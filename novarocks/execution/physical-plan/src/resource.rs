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

#[cfg(test)]
use crate::testkit::unit_fixture::DefinitionFixture;
use arrow_schema::{
    DECIMAL32_MAX_PRECISION, DECIMAL32_MAX_SCALE, DECIMAL64_MAX_PRECISION, DECIMAL64_MAX_SCALE,
    DECIMAL128_MAX_PRECISION, DECIMAL128_MAX_SCALE, DECIMAL256_MAX_PRECISION, DECIMAL256_MAX_SCALE,
    DataType, Field, TimeUnit,
};

use novarocks_scalar_types::MAX_VALUE_TYPE_DEPTH;
use novarocks_scalar_types::{
    ArrowTypeProfile, CompileCheckpoints, CompileControlError, ValueTypeError, ValueTypeVisit,
    validate_arrow_layout_structure_with_profile_observed,
};

use crate::validation::ValidationContext;
use crate::{
    AggregateBinding, BoundFunction, BoundTableFunction, ExprKind, Fragment, FragmentCuts,
    FunctionArgumentType, NodeKind, PhysicalPlan, Relation, RuntimeFilter, RuntimeFilterCoverage,
    RuntimeFilterCoverageNode, RuntimeFilterDomain, ValidationError, ValueType, WriterFinishSpec,
    WriterRelationSchema,
};

pub(crate) fn validate_fragment_types(fragment: &Fragment, errors: &mut ValidationContext) {
    let Ok(()) = fragment_types(fragment, errors, &mut PlainTypeValidation);
}
pub(crate) fn validate_cut_types(
    fragment: &Fragment,
    cuts: &FragmentCuts,
    errors: &mut ValidationContext,
) {
    let Ok(()) = cut_types(fragment, cuts, errors, &mut PlainTypeValidation);
}
pub(crate) fn validate_plan_types(plan: &PhysicalPlan, errors: &mut ValidationContext) {
    for fragment in plan.fragments().values() {
        validate_fragment_types(fragment, errors);
    }
    if let Some(port) = plan.result_port() {
        for (index, field) in port.fields.iter().enumerate() {
            validate_value_type(&field.ty, &format!("result.fields[{index}].type"), errors);
        }
    }
    for (id, filter) in plan.runtime_filters() {
        let Ok(()) = validate_runtime_filter_types(
            filter,
            &format!("runtime_filters[{}]", id.get()),
            errors,
            &mut PlainTypeValidation,
        );
    }
}
pub(crate) fn validate_fragment_types_in(
    fragment: &Fragment,
    errors: &mut ValidationContext,
    resources: &mut ControlResourceCounter,
    admit: &mut TypeAdmission<'_>,
    work: &mut CompileCheckpoints<'_>,
) -> Result<(), ControlResourceError> {
    fragment_types(
        fragment,
        errors,
        &mut CallerTypeValidation {
            resources,
            admit,
            work,
        },
    )?;
    Ok(())
}
pub(crate) fn validate_cut_types_in(
    fragment: &Fragment,
    cuts: &FragmentCuts,
    errors: &mut ValidationContext,
    resources: &mut ControlResourceCounter,
    admit: &mut TypeAdmission<'_>,
    work: &mut CompileCheckpoints<'_>,
) -> Result<(), ControlResourceError> {
    cut_types(
        fragment,
        cuts,
        errors,
        &mut CallerTypeValidation {
            resources,
            admit,
            work,
        },
    )?;
    Ok(())
}
#[cfg(test)]
pub(crate) fn validate_filter_types_in(
    filter: &RuntimeFilter,
    path: &str,
    errors: &mut ValidationContext,
    resources: &mut ControlResourceCounter,
    admit: &mut TypeAdmission<'_>,
    work: &mut CompileCheckpoints<'_>,
) -> Result<(), ControlResourceError> {
    validate_runtime_filter_types(
        filter,
        path,
        errors,
        &mut CallerTypeValidation {
            resources,
            admit,
            work,
        },
    )
}

pub(crate) fn validate_result_type_in(
    ty: &ValueType,
    path: &str,
    errors: &mut ValidationContext,
    resources: &mut ControlResourceCounter,
    admit: &mut TypeAdmission<'_>,
    work: &mut CompileCheckpoints<'_>,
) -> Result<(), ControlResourceError> {
    validate_value_type_in(
        ty,
        path,
        errors,
        &mut CallerTypeValidation {
            resources,
            admit,
            work,
        },
    )
}

fn cut_types<P: TypeValidationPolicy>(
    fragment: &Fragment,
    cuts: &FragmentCuts,
    errors: &mut ValidationContext,
    policy: &mut P,
) -> Result<(), P::Error> {
    let prefix = format!("fragments[{}].cuts", fragment.id().get());
    for (index, cut) in cuts.inbound.iter().enumerate() {
        if let crate::ExchangePayloadContract::WriterResults(writer) = &cut.payload {
            validate_writer_result_cut_types(
                writer,
                &format!("{prefix}.inbound[{index}].writer_result"),
                errors,
                policy,
            )?
        }
        for (ordinal, import) in cut.imports.iter().enumerate() {
            validate_value_type_core(
                &import.source.ty,
                &format!("{prefix}.inbound[{index}].imports[{ordinal}].type"),
                errors,
                policy,
            )?;
        }
    }
    for (index, cut) in cuts.outbound.iter().enumerate() {
        if let crate::ExchangePayloadContract::WriterResults(writer) = &cut.payload {
            validate_writer_result_cut_types(
                writer,
                &format!("{prefix}.outbound[{index}].writer_result"),
                errors,
                policy,
            )?
        }
        for (ordinal, value) in cut.projection.iter().enumerate() {
            validate_value_type_core(
                &value.ty,
                &format!("{prefix}.outbound[{index}].projection[{ordinal}].type"),
                errors,
                policy,
            )?;
        }
        for (ordinal, import) in cut.destination_imports.iter().enumerate() {
            validate_value_type_core(
                &import.source.ty,
                &format!("{prefix}.outbound[{index}].destination_imports[{ordinal}].type"),
                errors,
                policy,
            )?;
        }
    }

    for (index, filter) in cuts.runtime_filters.iter().enumerate() {
        validate_filter_domain(
            &filter.domain,
            &format!("{prefix}.runtime_filters[{index}]"),
            errors,
            policy,
        )?;
    }
    Ok(())
}

fn validate_writer_result_cut_types<P: TypeValidationPolicy>(
    writer: &crate::WriterResultCut,
    path: &str,
    errors: &mut ValidationContext,
    policy: &mut P,
) -> Result<(), P::Error> {
    for (ordinal, field) in writer.fields.iter().enumerate() {
        validate_value_type_core(
            &field.ty,
            &format!("{path}.fields[{ordinal}].type"),
            errors,
            policy,
        )?;
    }
    Ok(())
}

fn fragment_types<P: TypeValidationPolicy>(
    fragment: &Fragment,
    errors: &mut ValidationContext,
    policy: &mut P,
) -> Result<(), P::Error> {
    let prefix = format!("fragments[{}]", fragment.id().get());
    validate_request_table_types(fragment.call_requests(), errors);
    for (id, value) in fragment.values() {
        validate_value_type_core(
            &value.ty,
            &format!("{prefix}.values[{}].type", id.get()),
            errors,
            policy,
        )?;
    }
    for node in fragment.nodes().values() {
        let Some(unit) = &node.expressions else {
            continue;
        };
        for port in unit.ports() {
            for (value, ty) in &port.values {
                validate_value_type_core(
                    ty,
                    &format!(
                        "{prefix}.nodes[{}].ports.value[{}]",
                        node.id.get(),
                        value.get()
                    ),
                    errors,
                    policy,
                )?;
            }
        }
        for expression in unit.definitions() {
            let path = format!(
                "{prefix}.nodes[{}].expressions[{}]",
                node.id.get(),
                expression.id.get()
            );
            validate_value_type_core(&expression.ty, &format!("{path}.type"), errors, policy)?;
            validate_expression_types(&expression.kind, &path, errors, policy)?;
        }
        for request in unit.requests().values() {
            if let Some(path) = &request.json_path {
                use novarocks_function_types::json_path::JsonPathSourceFact;
                path.visit_source_facts(|fact| {
                    policy.visit()?;
                    if let JsonPathSourceFact::ValueType(ty) = fact {
                        validate_value_type_core(ty, "requests.json_path.type", errors, policy)?;
                    }
                    Ok::<_, P::Error>(())
                })?;
            }
            let result = validate_request_types(request, errors, &mut |_| {
                Ok::<(), std::convert::Infallible>(())
            });
            match result {
                Ok(()) => {}
                Err(never) => match never {},
            }
        }
    }
    for (id, node) in fragment.nodes() {
        validate_node_types(
            &node.kind,
            &format!("{prefix}.nodes[{}]", id.get()),
            errors,
            policy,
        )?;
    }
    Ok(())
}

fn validate_expression_types<P: TypeValidationPolicy>(
    kind: &ExprKind,
    path: &str,
    errors: &mut ValidationContext,
    policy: &mut P,
) -> Result<(), P::Error> {
    match kind {
        ExprKind::FunctionCall { function, .. } => {
            validate_function_types(function, &format!("{path}.function"), errors, policy)?;
        }
        ExprKind::Lambda {
            parameter_types, ..
        } => {
            for (index, ty) in parameter_types.iter().enumerate() {
                validate_value_type_core(
                    ty,
                    &format!("{path}.parameter_types[{index}]"),
                    errors,
                    policy,
                )?;
            }
        }
        ExprKind::Cast { target, .. } => {
            validate_data_type_with_profile_core(
                target,
                ArrowTypeProfile::CanonicalValue,
                &format!("{path}.target"),
                errors,
                policy,
            )?;
        }
        _ => {}
    };
    Ok(())
}

fn validate_function_types<P: TypeValidationPolicy>(
    function: &BoundFunction,
    path: &str,
    errors: &mut ValidationContext,
    policy: &mut P,
) -> Result<(), P::Error> {
    validate_argument_types(&function.argument_types, path, errors, policy)?;
    validate_value_type_core(
        &function.result_type,
        &format!("{path}.result_type"),
        errors,
        policy,
    )?;
    Ok(())
}

fn validate_table_function_types<P: TypeValidationPolicy>(
    function: &BoundTableFunction,
    path: &str,
    errors: &mut ValidationContext,
    policy: &mut P,
) -> Result<(), P::Error> {
    validate_argument_types(&function.argument_types, path, errors, policy)?;
    for (index, ty) in function.result_types.iter().enumerate() {
        validate_value_type_core(ty, &format!("{path}.result_types[{index}]"), errors, policy)?;
    }
    Ok(())
}

fn validate_argument_types<P: TypeValidationPolicy>(
    argument_types: &[FunctionArgumentType],
    path: &str,
    errors: &mut ValidationContext,
    policy: &mut P,
) -> Result<(), P::Error> {
    for (index, argument) in argument_types.iter().enumerate() {
        match argument {
            FunctionArgumentType::Value(ty) => validate_value_type_core(
                ty,
                &format!("{path}.argument_types[{index}]"),
                errors,
                policy,
            )?,
            FunctionArgumentType::CandidateGroup { element_type } => validate_value_type_core(
                element_type,
                &format!("{path}.argument_types[{index}].element_type"),
                errors,
                policy,
            )?,
            FunctionArgumentType::Lambda {
                parameter_types,
                result_type,
            } => {
                for (parameter, ty) in parameter_types.iter().enumerate() {
                    validate_value_type_core(
                        ty,
                        &format!("{path}.argument_types[{index}].parameter_types[{parameter}]"),
                        errors,
                        policy,
                    )?;
                }
                validate_value_type_core(
                    result_type,
                    &format!("{path}.argument_types[{index}].result_type"),
                    errors,
                    policy,
                )?;
            }
        }
    }
    Ok(())
}

fn validate_aggregate_binding_types<P: TypeValidationPolicy>(
    binding: &AggregateBinding,
    path: &str,
    errors: &mut ValidationContext,
    policy: &mut P,
) -> Result<(), P::Error> {
    validate_function_types(
        &binding.function,
        &format!("{path}.function"),
        errors,
        policy,
    )?;
    if let Some(state) = &binding.merge_state {
        validate_value_type_core(
            &state.intermediate_type,
            &format!("{path}.intermediate_type"),
            errors,
            policy,
        )?;
    }
    Ok(())
}

fn validate_node_types<P: TypeValidationPolicy>(
    kind: &NodeKind,
    path: &str,
    errors: &mut ValidationContext,
    policy: &mut P,
) -> Result<(), P::Error> {
    if let Some((_, calls)) = kind.aggregate_contract() {
        for (index, call) in calls.iter().enumerate() {
            validate_aggregate_binding_types(
                &call.binding,
                &format!("{path}.calls[{index}].binding"),
                errors,
                policy,
            )?;
        }
    }
    match kind {
        NodeKind::Scan { relation, .. } => {
            validate_relation_types(relation, &format!("{path}.relation"), errors, policy)?;
        }
        NodeKind::Window(spec) => {
            for (ordinal, call) in spec.calls.iter().enumerate() {
                validate_function_types(
                    &call.binding,
                    &format!("{path}.calls[{ordinal}].binding"),
                    errors,
                    policy,
                )?;
                if let Some(binding) = &call.aggregate_binding {
                    validate_aggregate_binding_types(
                        binding,
                        &format!("{path}.calls[{ordinal}].aggregate_binding"),
                        errors,
                        policy,
                    )?;
                }
            }
        }
        NodeKind::SystemRelation { output_fields, .. } => {
            for field in output_fields.iter() {
                visit_field(field, policy)?;
            }
        }

        NodeKind::TableFunction { function, .. } => {
            validate_table_function_types(function, &format!("{path}.function"), errors, policy)?;
        }
        NodeKind::ChangeEventExpand { events, .. } => {
            for event in events {
                for assignment in &event.assignments {
                    if let Some(declaration) = &assignment.write_input {
                        validate_value_type_core(&declaration.input, path, errors, policy)?;
                        if let Some(storage) = &declaration.storage {
                            validate_value_type_core(storage, path, errors, policy)?;
                        }
                    }
                }
            }
        }
        NodeKind::TableWriter { target } => {
            for (index, field) in target.target_fields.iter().enumerate() {
                validate_value_type_core(
                    &field.ty,
                    &format!("{path}.target_fields[{index}].type"),
                    errors,
                    policy,
                )?;
                if let Some(storage) = &field.storage_type {
                    validate_value_type_core(
                        storage,
                        &format!("{path}.target_fields[{index}].storage"),
                        errors,
                        policy,
                    )?;
                }
            }
            validate_writer_schema_types(
                &target.output_schema,
                &format!("{path}.output_schema"),
                errors,
                policy,
            )?;
            for (index, aggregate) in target.partial_aggregates.iter().enumerate() {
                validate_aggregate_binding_types(
                    &aggregate.binding,
                    &format!("{path}.partial_aggregates[{index}].binding"),
                    errors,
                    policy,
                )?;
            }
        }
        NodeKind::TableFinish(spec) => validate_writer_finish_types(spec, path, errors, policy)?,

        _ => {}
    };
    Ok(())
}

fn validate_writer_finish_types<P: TypeValidationPolicy>(
    spec: &WriterFinishSpec,
    path: &str,
    errors: &mut ValidationContext,
    policy: &mut P,
) -> Result<(), P::Error> {
    validate_writer_schema_types(
        &spec.input_schema,
        &format!("{path}.input_schema"),
        errors,
        policy,
    )?;
    validate_writer_schema_types(
        &spec.output_schema,
        &format!("{path}.output_schema"),
        errors,
        policy,
    )?;
    for (index, aggregate) in spec.final_aggregates.iter().enumerate() {
        validate_aggregate_binding_types(
            &aggregate.binding,
            &format!("{path}.final_aggregates[{index}].binding"),
            errors,
            policy,
        )?;
    }

    Ok(())
}

fn validate_writer_schema_types<P: TypeValidationPolicy>(
    schema: &WriterRelationSchema,
    path: &str,
    errors: &mut ValidationContext,
    policy: &mut P,
) -> Result<(), P::Error> {
    for (index, field) in schema.fields.iter().enumerate() {
        validate_value_type_core(
            &field.ty,
            &format!("{path}.fields[{index}].type"),
            errors,
            policy,
        )?;
    }
    Ok(())
}

fn validate_relation_types<P: TypeValidationPolicy>(
    relation: &Relation,
    path: &str,
    errors: &mut ValidationContext,
    policy: &mut P,
) -> Result<(), P::Error> {
    let schema = match relation {
        Relation::Data(relation) => relation.schema.as_ref(),
        Relation::Metadata(relation) => relation.schema.as_ref(),
    };
    for (index, field) in schema.iter().enumerate() {
        validate_value_type_core(
            &field.ty,
            &format!("{path}.schema[{index}].type"),
            errors,
            policy,
        )?;
    }
    Ok(())
}

fn validate_filter_domain<P: TypeValidationPolicy>(
    domain: &RuntimeFilterDomain,
    path: &str,
    errors: &mut ValidationContext,
    policy: &mut P,
) -> Result<(), P::Error> {
    match domain {
        RuntimeFilterDomain::Membership { ty, .. } => {
            validate_value_type_core(ty, &format!("{path}.domain.type"), errors, policy)?;
        }
        RuntimeFilterDomain::Ordered { key, .. } => {
            validate_value_type_core(&key.ty, &format!("{path}.domain.key.type"), errors, policy)?;
        }
    }

    Ok(())
}

fn validate_runtime_filter_types<P: TypeValidationPolicy>(
    filter: &RuntimeFilter,
    path: &str,
    errors: &mut ValidationContext,
    policy: &mut P,
) -> Result<(), P::Error> {
    validate_filter_domain(&filter.domain, path, errors, policy)?;
    validate_coverage_size(
        &filter.availability_coverage,
        &format!("{path}.availability_coverage"),
        errors,
    );

    validate_coverage_size(
        &filter.terminal_coverage,
        &format!("{path}.terminal_coverage"),
        errors,
    );

    Ok(())
}
fn validate_coverage_size(
    coverage: &RuntimeFilterCoverage,
    path: &str,
    errors: &mut ValidationContext,
) {
    if coverage.nodes.len() > errors.limits().runtime_filter_coverage_nodes {
        errors.push(ValidationError::resource_limit(
            path,
            format!(
                "contains more than {} arena nodes",
                errors.limits().runtime_filter_coverage_nodes
            ),
        ));
        return;
    }
    let mut child_references = 0_usize;
    for node in &coverage.nodes {
        if let RuntimeFilterCoverageNode::AllOf { children }
        | RuntimeFilterCoverageNode::AnyOf { children } = node
        {
            child_references = child_references.saturating_add(children.len());
            if child_references > errors.limits().runtime_filter_coverage_nodes {
                errors.push(ValidationError::resource_limit(
                    path,
                    format!(
                        "contains more than {} child references",
                        errors.limits().runtime_filter_coverage_nodes
                    ),
                ));
                return;
            }
        }
    }
}

use crate::ValidationErrorCategory;
use novarocks_scalar_types::{
    ControlOwnedResourceFacts, ControlResourceCounter, ControlResourceError,
};

type TypeAdmission<'a> =
    dyn FnMut(&ControlOwnedResourceFacts) -> Result<(), CompileControlError> + 'a;
const TYPE_USIZE_WIDTH: usize = usize::MAX.ilog10() as usize + 1;

// These closed reports charge literal and decimal output bytes, at most
// two fragments per argument plus the tail, and the existing validation
// weights per argument and decimal digit. No formatter internals are assumed.
struct TypeMessageBound {
    bytes: usize,
    work: usize,
}
const fn type_message_bound(
    bytes: usize,
    arguments: usize,
    decimal_digits: usize,
) -> TypeMessageBound {
    TypeMessageBound {
        bytes,
        work: bytes + 2 * arguments + 1 + 32 * arguments + 16 * decimal_digits,
    }
}

trait TypeValidationPolicy {
    type Error;
    fn visit(&mut self) -> Result<(), Self::Error>;
    fn message(
        &mut self,
        category: ValidationErrorCategory,
        path: &str,
        message: &'static str,
        errors: &mut ValidationContext,
    ) -> Result<(), Self::Error>;
    fn formatted(
        &mut self,
        category: ValidationErrorCategory,
        path: &str,
        args: std::fmt::Arguments<'_>,
        bound: TypeMessageBound,
        errors: &mut ValidationContext,
    ) -> Result<(), Self::Error>;
    fn logical(
        &mut self,
        ty: &ValueType,
        path: &str,
        errors: &mut ValidationContext,
    ) -> Result<(), Self::Error>;
}

struct PlainTypeValidation;
impl TypeValidationPolicy for PlainTypeValidation {
    type Error = std::convert::Infallible;
    fn visit(&mut self) -> Result<(), Self::Error> {
        Ok(())
    }
    fn message(
        &mut self,
        category: ValidationErrorCategory,
        path: &str,
        message: &'static str,
        errors: &mut ValidationContext,
    ) -> Result<(), Self::Error> {
        errors.push(ValidationError::categorized(category, path, message));
        Ok(())
    }
    fn formatted(
        &mut self,
        category: ValidationErrorCategory,
        path: &str,
        args: std::fmt::Arguments<'_>,
        _: TypeMessageBound,
        errors: &mut ValidationContext,
    ) -> Result<(), Self::Error> {
        errors.push(ValidationError::categorized(
            category,
            path,
            args.to_string(),
        ));
        Ok(())
    }
    fn logical(
        &mut self,
        ty: &ValueType,
        path: &str,
        errors: &mut ValidationContext,
    ) -> Result<(), Self::Error> {
        if let Err(error) = ty.validate() {
            errors.push(ValidationError::new(path, error.to_string()));
        }
        Ok(())
    }
}

struct CallerTypeValidation<'a, 'control> {
    resources: &'a mut ControlResourceCounter,
    admit: &'a mut TypeAdmission<'a>,
    work: &'a mut CompileCheckpoints<'control>,
}
impl CallerTypeValidation<'_, '_> {
    fn gate(&mut self) -> Result<(), ControlResourceError> {
        (self.admit)(&self.resources.facts()).map_err(Into::into)
    }
}

impl TypeValidationPolicy for CallerTypeValidation<'_, '_> {
    type Error = ControlResourceError;
    fn visit(&mut self) -> Result<(), Self::Error> {
        self.resources.work(1)?;
        self.gate()?;
        self.work.step().map_err(Into::into)
    }
    fn message(
        &mut self,
        category: ValidationErrorCategory,
        path: &str,
        message: &'static str,
        errors: &mut ValidationContext,
    ) -> Result<(), Self::Error> {
        self.formatted(
            category,
            path,
            format_args!("{message}"),
            type_message_bound(message.len(), 1, 0),
            errors,
        )
    }
    fn formatted(
        &mut self,
        category: ValidationErrorCategory,
        path: &str,
        args: std::fmt::Arguments<'_>,
        bound: TypeMessageBound,
        errors: &mut ValidationContext,
    ) -> Result<(), Self::Error> {
        self.resources.work(bound.work)?;
        // Combine formatter work with the helper's complete known invoice;
        // no callback or formatter runs before that single parent gate.
        errors.report_formatted_in(
            category,
            path,
            args,
            bound.bytes,
            self.resources,
            self.admit,
            self.work,
        )
    }
    fn logical(
        &mut self,
        ty: &ValueType,
        _path: &str,
        _errors: &mut ValidationContext,
    ) -> Result<(), Self::Error> {
        // The immutable semantic author has already validated shape and
        // domains. Observe its actual borrowed tree; metadata grants no type.
        novarocks_scalar_types::visit_value_type_observed(ty.value_type(), |visit| {
            self.resources.work(1)?;
            self.gate()?;
            self.work.step()?;
            if let novarocks_scalar_types::ValueSemanticVisit::NamedField(field) = visit {
                for _ in field.name().bytes() {
                    self.resources.work(1)?;
                    self.gate()?;
                    self.work.step()?;
                }
            }
            Ok::<_, ControlResourceError>(())
        })
    }
}

pub(crate) fn validate_value_type(ty: &ValueType, path: &str, errors: &mut ValidationContext) {
    match validate_value_type_core(ty, path, errors, &mut PlainTypeValidation) {
        Ok(()) => {}
        Err(never) => match never {},
    }
}
fn validate_value_type_in(
    ty: &ValueType,
    path: &str,
    errors: &mut ValidationContext,
    policy: &mut CallerTypeValidation<'_, '_>,
) -> Result<(), ControlResourceError> {
    validate_value_type_core(ty, path, errors, policy)
}
fn validate_value_type_core<P: TypeValidationPolicy>(
    ty: &ValueType,
    path: &str,
    errors: &mut ValidationContext,
    policy: &mut P,
) -> Result<(), P::Error> {
    validate_data_type_with_profile_core(
        ty.data_type(),
        ArrowTypeProfile::CanonicalValue,
        path,
        errors,
        policy,
    )?;

    policy.logical(ty, path, errors)
}
#[cfg(test)]
fn validate_data_type_core<P: TypeValidationPolicy>(
    root: &DataType,
    path: &str,
    errors: &mut ValidationContext,
    policy: &mut P,
) -> Result<(), P::Error> {
    validate_data_type_with_profile_core(root, ArrowTypeProfile::Physical, path, errors, policy)
}

enum TypeWalkFailure<E> {
    Shape(ValueTypeError),
    Caller(E),
}

impl<E> From<ValueTypeError> for TypeWalkFailure<E> {
    fn from(error: ValueTypeError) -> Self {
        Self::Shape(error)
    }
}

fn validate_data_type_with_profile_core<P: TypeValidationPolicy>(
    root: &DataType,
    profile: ArrowTypeProfile,
    path: &str,
    errors: &mut ValidationContext,
    policy: &mut P,
) -> Result<(), P::Error> {
    let result = validate_arrow_layout_structure_with_profile_observed(root, profile, |event| {
        match event {
            ValueTypeVisit::TypeNode(data_type) => {
                validate_type_node(data_type, path, errors, policy)
            }
            ValueTypeVisit::Field(field) => visit_field(field, policy),
            ValueTypeVisit::ChildEdge(_) => Ok(()),
        }
        .map_err(TypeWalkFailure::Caller)
    });
    match result {
        Ok(()) => Ok(()),
        Err(TypeWalkFailure::Caller(error)) => Err(error),
        Err(TypeWalkFailure::Shape(ValueTypeError::TooDeep)) => policy.formatted(
            ValidationErrorCategory::UnsupportedCapability,
            path,
            format_args!(
                "Arrow data type exceeds the nesting depth limit of {MAX_VALUE_TYPE_DEPTH}"
            ),
            type_message_bound(
                "Arrow data type exceeds the nesting depth limit of ".len() + TYPE_USIZE_WIDTH,
                1,
                TYPE_USIZE_WIDTH,
            ),
            errors,
        ),
        Err(TypeWalkFailure::Shape(error)) => {
            let message = match error {
                ValueTypeError::InvalidType(message) => message,
                _ => "invalid Arrow carrier type",
            };
            policy.message(
                ValidationErrorCategory::StructuralInvariant,
                path,
                message,
                errors,
            )
        }
    }
}

fn validate_type_node<P: TypeValidationPolicy>(
    data_type: &DataType,
    path: &str,
    errors: &mut ValidationContext,
    policy: &mut P,
) -> Result<(), P::Error> {
    match data_type {
        DataType::FixedSizeBinary(size) | DataType::FixedSizeList(_, size) if *size < 0 => {
            policy.formatted(
                ValidationErrorCategory::StructuralInvariant,
                path,
                format_args!("Arrow fixed-size length {size} is negative"),
                type_message_bound("Arrow fixed-size length  is negative".len() + 11, 1, 11),
                errors,
            )?;
        }
        DataType::Time32(unit) if !matches!(unit, TimeUnit::Second | TimeUnit::Millisecond) => {
            policy.message(
                ValidationErrorCategory::StructuralInvariant,
                path,
                "Arrow Time32 must use second or millisecond units",
                errors,
            )?;
        }
        DataType::Time64(unit) if !matches!(unit, TimeUnit::Microsecond | TimeUnit::Nanosecond) => {
            policy.message(
                ValidationErrorCategory::StructuralInvariant,
                path,
                "Arrow Time64 must use microsecond or nanosecond units",
                errors,
            )?;
        }
        DataType::Decimal32(precision, scale) => validate_decimal_core(
            path,
            *precision,
            *scale,
            DECIMAL32_MAX_PRECISION,
            DECIMAL32_MAX_SCALE,
            errors,
            policy,
        )?,
        DataType::Decimal64(precision, scale) => validate_decimal_core(
            path,
            *precision,
            *scale,
            DECIMAL64_MAX_PRECISION,
            DECIMAL64_MAX_SCALE,
            errors,
            policy,
        )?,
        DataType::Decimal128(precision, scale) => validate_decimal_core(
            path,
            *precision,
            *scale,
            DECIMAL128_MAX_PRECISION,
            DECIMAL128_MAX_SCALE,
            errors,
            policy,
        )?,
        DataType::Decimal256(precision, scale) => validate_decimal_core(
            path,
            *precision,
            *scale,
            DECIMAL256_MAX_PRECISION,
            DECIMAL256_MAX_SCALE,
            errors,
            policy,
        )?,
        _ => {}
    }
    policy.visit()
}

fn visit_field<P: TypeValidationPolicy>(field: &Field, policy: &mut P) -> Result<(), P::Error> {
    policy.visit()?;
    // Arrow 60 Metadata iterates actual ordered entries, independent of any
    // previously discarded source HashMap capacity.
    for _ in field.metadata() {
        policy.visit()?;
    }
    Ok(())
}

fn validate_decimal_core<P: TypeValidationPolicy>(
    path: &str,
    precision: u8,
    scale: i8,
    max_precision: u8,
    max_scale: i8,
    errors: &mut ValidationContext,
    policy: &mut P,
) -> Result<(), P::Error> {
    if precision == 0 || precision > max_precision || scale < -max_scale || scale > max_scale {
        policy.formatted(ValidationErrorCategory::StructuralInvariant, path,
            format_args!("Arrow decimal precision/scale ({precision}, {scale}) is outside 1..={max_precision} and -{max_scale}..={max_scale}"),
            // Two u8 and three i8 formatted occurrences, including signs.
            type_message_bound("Arrow decimal precision/scale (, ) is outside 1..= and -..=".len() + 2 * 3 + 3 * 4, 5, 2 * 3 + 3 * 4), errors)?;
    }
    Ok(())
}

fn validate_call_request_type_with<E>(
    ty: &ValueType,
    path: &str,
    errors: &mut ValidationContext,
    observe: &mut impl FnMut(bool) -> Result<(), E>,
) -> Result<(), E> {
    // This is the original bounded type author, including its own scratch.
    // Bracketing it does not claim cooperation inside that opaque delegate.
    observe(true)?;
    validate_value_type(ty, path, errors);

    observe(false)?;
    observe(true)
}

fn validate_request_types<E>(
    request: &crate::PhysicalCallRequest,
    errors: &mut ValidationContext,
    observe: &mut impl FnMut(bool) -> Result<(), E>,
) -> Result<(), E> {
    use novarocks_function_types::FunctionArgument;

    for argument in &request.arguments {
        observe(false)?;
        match argument {
            FunctionArgument::Value { value_type, .. } => {
                validate_call_request_type_with(
                    value_type,
                    "requests.argument.type",
                    errors,
                    observe,
                )?;
            }
            FunctionArgument::CandidateGroup {
                element_type,
                members,
            } => {
                validate_call_request_type_with(
                    element_type,
                    "requests.candidates.element_type",
                    errors,
                    observe,
                )?;
                for member in members {
                    observe(false)?;
                    validate_call_request_type_with(
                        &member.value_type,
                        "requests.candidates.member.type",
                        errors,
                        observe,
                    )?;
                }
            }
            FunctionArgument::Lambda {
                parameter_types,
                result_type,
            } => {
                for ty in parameter_types {
                    observe(false)?;
                    validate_call_request_type_with(
                        ty,
                        "requests.lambda.parameter",
                        errors,
                        observe,
                    )?;
                }
                validate_call_request_type_with(
                    result_type,
                    "requests.lambda.result",
                    errors,
                    observe,
                )?;
            }
        }
    }
    if let Some(ty) = &request.expected_result_type {
        validate_call_request_type_with(ty, "requests.constraint.type", errors, observe)?;
    }
    Ok(())
}

fn validate_request_table_types(
    requests: &crate::FragmentCallRequests,
    errors: &mut ValidationContext,
) {
    let result = validate_request_table_types_with(requests, errors, &mut |_| {
        Ok::<(), std::convert::Infallible>(())
    });
    match result {
        Ok(()) => {}
        Err(never) => match never {},
    }
}

fn validate_request_table_types_with<E>(
    requests: &crate::FragmentCallRequests,
    errors: &mut ValidationContext,
    observe: &mut impl FnMut(bool) -> Result<(), E>,
) -> Result<(), E> {
    for request in requests.entries().values() {
        observe(false)?;
        validate_request_types(request, errors, observe)?;
    }
    Ok(())
}
pub(crate) fn validate_call_request_source_observed(
    requests: &[(crate::PhysicalCallSite, crate::PhysicalCallRequest)],
    work: &mut CompileCheckpoints<'_>,
) -> Result<(), crate::CallRequestError> {
    let mut errors = ValidationContext::new();
    for (_, request) in requests {
        work.step()?;
        validate_request_types(request, &mut errors, &mut |opaque| {
            if opaque { work.flush() } else { work.step() }
        })?;
    }

    if !errors.is_empty() {
        return Err(crate::CallRequestError::Structure(
            crate::ValidationErrors::from_collector(errors),
        ));
    }
    Ok(())
}
pub(crate) fn validate_call_request_table_observed(
    requests: &crate::FragmentCallRequests,
    work: &mut CompileCheckpoints<'_>,
) -> Result<(), crate::CallRequestError> {
    let mut errors = ValidationContext::new();

    validate_request_table_types_with(requests, &mut errors, &mut |opaque| {
        if opaque { work.flush() } else { work.step() }
    })?;

    if !errors.is_empty() {
        return Err(crate::CallRequestError::Structure(
            crate::ValidationErrors::from_collector(errors),
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests;
