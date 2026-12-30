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

//! Original checked-package type occurrences for the sender composer.
//! This visitor borrows owners without validating, cloning, interning, or
//! assigning IDs. Admission, type laws, source invoices and scopes belong to
//! the caller. Repeated stored occurrences remain repeated callbacks.

use crate::physical_type_v2::WriterTypeRootRole;
#[cfg(test)]
use arrow::datatypes::DataType;
use arrow::datatypes::Field;
use novarocks_connector_types::{
    ConnectorWriteFieldBinding, ConnectorWriteInputShape, ConnectorWriteRecipeDraft,
};
use novarocks_function_types::json_path::JsonPathSourceFact;
use novarocks_physical_plan as p;
use novarocks_scalar_types::{CompileCheckpoints, CompileControlError};
use std::sync::Arc;

#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd)]
pub(crate) enum BindingOccurrence {
    Scalar {
        node: p::NodeId,
        definition: p::ExprId,
    },
    Window {
        node: p::NodeId,
        ordinal: usize,
    },
    WindowAggregate {
        node: p::NodeId,
        ordinal: usize,
    },
    Aggregate {
        node: p::NodeId,
        ordinal: usize,
        call: p::AggregateCallId,
    },
    Table(p::NodeId),
    WriterPartial {
        node: p::NodeId,
        ordinal: usize,
    },
    FinishFinal {
        node: p::NodeId,
        ordinal: usize,
    },
}

/// A static source key keeps unit definitions separate from relation sites.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd)]
pub(crate) enum RequestAddress {
    Unit {
        node: p::NodeId,
        definition: p::ExprId,
    },
    Relation(p::PhysicalCallSite),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd)]
pub(crate) enum CutDirection {
    Inbound,
    Outbound,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd)]
pub(crate) enum PackageTypeOwner {
    Value(p::ValueId),
    SystemRelation(p::NodeId),
    Expression {
        node: p::NodeId,
        definition: p::ExprId,
    },
    UnitPort {
        node: p::NodeId,
        port: usize,
        ordinal: usize,
    },
    Binding(BindingOccurrence),
    Relation(p::NodeId),
    WriterTarget(p::NodeId),
    ChangeAssignment {
        node: p::NodeId,
        event: usize,
        assignment: usize,
    },
    WriterOutput(p::NodeId),
    FinishInput(p::NodeId),
    FinishOutput(p::NodeId),
    Cut {
        direction: CutDirection,
        ordinal: usize,
        edge: p::EdgeId,
    },
    RuntimeFilter {
        ordinal: usize,
        id: p::RuntimeFilterId,
    },
    Constant(p::ConstantPoolId),
    Request(RequestAddress),
    Result,
    Scan(p::NodeId),
    Recipe(p::NodeId),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd)]
pub(crate) enum PackageTypeChannel {
    Value,
    Result(usize),
    Argument(usize),
    LambdaParameter {
        argument: usize,
        ordinal: usize,
    },
    LambdaResult(usize),
    CandidateMember {
        argument: usize,
        ordinal: usize,
    },
    ExpressionLambdaParameter(usize),
    CastTarget,
    WriteInput,
    Storage,
    Intermediate,
    Field(usize),
    StorageField(usize),
    ScanExecutionValue(usize),
    ScanSourceField(usize),
    CutImport(usize),
    CutProjection(usize),
    CutDestinationImport(usize),
    CutWriterResult(usize),
    ExpectedResult,
    JsonPath(usize),
    ConstantField,
    WriterField {
        role: WriterTypeRootRole,
        ordinal: usize,
    },
    WriterStorage {
        role: WriterTypeRootRole,
        ordinal: usize,
    },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd)]
pub(crate) struct PackageTypeOccurrence {
    pub fragment: p::FragmentId,
    pub owner: PackageTypeOwner,
    pub channel: PackageTypeChannel,
}

#[derive(Clone, Copy, Debug)]
pub(crate) enum PackageTypeSource<'source> {
    Value(&'source p::ValueType),
    MissingReadSchema,
    /// Cast contributes a carrier-only occurrence without inventing logical flags.
    Carrier,
    StrictField(&'source Arc<Field>),
    SourceField(&'source Arc<Field>),
    ExecutionField {
        field: &'source Arc<Field>,
        value: &'source p::ValueType,
    },
    /// The original immutable draft owns this inline field and writer law.
    WriterField {
        recipe: &'source ConnectorWriteRecipeDraft,
        role: WriterTypeRootRole,
        ordinal: usize,
        binding: &'source ConnectorWriteFieldBinding,
    },
}

#[cfg(test)]
type Visitor<'a, 'b, E> = dyn FnMut(
        PackageTypeOccurrence,
        PackageTypeSource<'a>,
        &mut CompileCheckpoints<'_>,
    ) -> Result<(), E>
    + 'b;

/// Numerical admission of a captured root and each actual visitor step.
/// Implementations retain caller ownership; this port adds no entry/footer.
pub(crate) trait PackageTypeSourceSink<'source, E> {
    fn capture(
        &mut self,
        occurrence: PackageTypeOccurrence,
        source: PackageTypeSource<'source>,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<(), E>;
    fn before_completed(&mut self) -> Result<(), E>;
}
#[cfg(test)]
struct CallbackSink<'a, 'b, E> {
    visitor: &'b mut Visitor<'a, 'b, E>,
}
#[cfg(test)]
impl<'a, E> PackageTypeSourceSink<'a, E> for CallbackSink<'a, '_, E> {
    fn capture(
        &mut self,
        occurrence: PackageTypeOccurrence,
        source: PackageTypeSource<'a>,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<(), E> {
        (self.visitor)(occurrence, source, work)
    }
    fn before_completed(&mut self) -> Result<(), E> {
        Ok(())
    }
}

struct Walk<'a, 'b, 'work, 'control, E> {
    fragment: p::FragmentId,
    sink: &'b mut dyn PackageTypeSourceSink<'a, E>,
    work: &'work mut CompileCheckpoints<'control>,
}
impl<'a, E: From<CompileControlError>> Walk<'a, '_, '_, '_, E> {
    fn emit(
        &mut self,
        owner: PackageTypeOwner,
        channel: PackageTypeChannel,
        source: PackageTypeSource<'a>,
    ) -> Result<(), E> {
        // Capture admission occurs before this operation's completed step,
        // including a caller carrying pending work from another real owner.
        self.sink.capture(
            PackageTypeOccurrence {
                fragment: self.fragment,
                owner,
                channel,
            },
            source,
            self.work,
        )?;
        self.completed()
    }
    fn value(
        &mut self,
        owner: PackageTypeOwner,
        channel: PackageTypeChannel,
        value: &'a p::ValueType,
    ) -> Result<(), E> {
        self.emit(owner, channel, PackageTypeSource::Value(value))
    }
    fn completed(&mut self) -> Result<(), E> {
        self.sink.before_completed()?;
        self.work.step().map_err(E::from)
    }
    fn arguments(
        &mut self,
        owner: PackageTypeOwner,
        arguments: &'a [p::FunctionArgumentType],
    ) -> Result<(), E> {
        for (argument, ty) in arguments.iter().enumerate() {
            match ty {
                p::FunctionArgumentType::Value(ty)
                | p::FunctionArgumentType::CandidateGroup { element_type: ty } => {
                    self.value(owner, PackageTypeChannel::Argument(argument), ty)?
                }
                p::FunctionArgumentType::Lambda {
                    parameter_types,
                    result_type,
                } => {
                    for (ordinal, ty) in parameter_types.iter().enumerate() {
                        self.value(
                            owner,
                            PackageTypeChannel::LambdaParameter { argument, ordinal },
                            ty,
                        )?;
                    }
                    self.value(
                        owner,
                        PackageTypeChannel::LambdaResult(argument),
                        result_type,
                    )?;
                }
            }
            self.completed()?;
        }
        Ok(())
    }
    fn request(
        &mut self,
        owner: PackageTypeOwner,
        request: &'a novarocks_expression_types::PhysicalCallRequest,
    ) -> Result<(), E> {
        for (argument, value) in request.arguments.iter().enumerate() {
            match value {
                p::StaticFunctionArgument::Value { value_type, .. } => {
                    self.value(owner, PackageTypeChannel::Argument(argument), value_type)?
                }
                p::StaticFunctionArgument::CandidateGroup {
                    element_type,
                    members,
                } => {
                    self.value(owner, PackageTypeChannel::Argument(argument), element_type)?;
                    for (ordinal, member) in members.iter().enumerate() {
                        self.value(
                            owner,
                            PackageTypeChannel::CandidateMember { argument, ordinal },
                            &member.value_type,
                        )?;
                    }
                }
                p::StaticFunctionArgument::Lambda {
                    parameter_types,
                    result_type,
                } => {
                    for (ordinal, ty) in parameter_types.iter().enumerate() {
                        self.value(
                            owner,
                            PackageTypeChannel::LambdaParameter { argument, ordinal },
                            ty,
                        )?;
                    }
                    self.value(
                        owner,
                        PackageTypeChannel::LambdaResult(argument),
                        result_type,
                    )?;
                }
            }
            self.completed()?;
        }
        if let Some(ty) = &request.expected_result_type {
            self.value(owner, PackageTypeChannel::ExpectedResult, ty)?;
        }
        self.completed()?;
        if let Some(path) = &request.json_path {
            let mut ordinal = 0;
            path.visit_source_facts(|fact| {
                if let JsonPathSourceFact::ValueType(ty) = fact {
                    self.value(owner, PackageTypeChannel::JsonPath(ordinal), ty)?;
                    ordinal += 1;
                } else {
                    self.completed()?;
                }
                Ok::<_, E>(())
            })?;
        }
        Ok(())
    }
    fn function(
        &mut self,
        occurrence: BindingOccurrence,
        function: &'a novarocks_expression_types::BoundFunction,
    ) -> Result<(), E> {
        let owner = PackageTypeOwner::Binding(occurrence);
        self.arguments(owner, &function.argument_types)?;
        self.value(owner, PackageTypeChannel::Result(0), &function.result_type)
    }
    fn aggregate(
        &mut self,
        occurrence: BindingOccurrence,
        binding: &'a p::AggregateBinding,
    ) -> Result<(), E> {
        self.function(occurrence, &binding.function)?;
        if let Some(intermediate) = binding.intermediate_type() {
            self.value(
                PackageTypeOwner::Binding(occurrence),
                PackageTypeChannel::Intermediate,
                intermediate,
            )?;
        }
        Ok(())
    }
    fn writer_schema(
        &mut self,
        owner: PackageTypeOwner,
        schema: &'a p::WriterRelationSchema,
    ) -> Result<(), E> {
        for (ordinal, field) in schema.fields.iter().enumerate() {
            self.value(owner, PackageTypeChannel::Field(ordinal), &field.ty)?;
        }
        self.completed()
    }
    fn writer_fields(
        &mut self,
        node: p::NodeId,
        recipe: &'a ConnectorWriteRecipeDraft,
        role: WriterTypeRootRole,
        fields: &'a [ConnectorWriteFieldBinding],
    ) -> Result<(), E> {
        for (ordinal, binding) in fields.iter().enumerate() {
            self.emit(
                PackageTypeOwner::Recipe(node),
                PackageTypeChannel::WriterField { role, ordinal },
                PackageTypeSource::WriterField {
                    recipe,
                    role,
                    ordinal,
                    binding,
                },
            )?;
            if let Some(storage) = binding.storage_type() {
                self.value(
                    PackageTypeOwner::Recipe(node),
                    PackageTypeChannel::WriterStorage { role, ordinal },
                    storage,
                )?;
            }
        }
        // Empty original roles are actual input occurrences as well.
        self.completed()
    }
}

/// Walk the checked owner in map/slice order. No root is structurally interned.
/// All callback errors return directly, with no enumerator entry or footer.
/// Work inside a callback is additional caller work, not this visitor's bill.
#[cfg(test)]
pub(crate) fn visit_package_type_sources<'source, E: From<CompileControlError>>(
    package: &'source p::FragmentPackage,
    visitor: &mut Visitor<'source, '_, E>,
    work: &mut CompileCheckpoints<'_>,
) -> Result<(), E> {
    visit_package_type_sources_admitted_in(package, &mut CallbackSink { visitor }, work)
}

/// The exact same occurrence walk, with a parent gate before each completed
/// step, including empty roles and nodes that carry no type roots.
pub(crate) fn visit_package_type_sources_admitted_in<'source, E: From<CompileControlError>>(
    package: &'source p::FragmentPackage,
    sink: &mut dyn PackageTypeSourceSink<'source, E>,
    work: &mut CompileCheckpoints<'_>,
) -> Result<(), E> {
    use PackageTypeChannel as C;
    use PackageTypeOwner as O;
    let fragment = package.fragment();
    let mut walk = Walk {
        fragment: fragment.id(),
        sink,
        work,
    };
    for (id, value) in fragment.values() {
        walk.value(O::Value(*id), C::Value, &value.ty)?;
        walk.completed()?;
    }
    for (node_id, node) in fragment.nodes() {
        if let Some(unit) = &node.expressions {
            for (port, input) in unit.ports().iter().enumerate() {
                for (ordinal, (_, ty)) in input.values.iter().enumerate() {
                    walk.value(
                        O::UnitPort {
                            node: *node_id,
                            port,
                            ordinal,
                        },
                        C::Value,
                        ty,
                    )?;
                }
                walk.completed()?;
            }
            for expression in unit.definitions() {
                let id = expression.id;
                walk.value(
                    O::Expression {
                        node: *node_id,
                        definition: id,
                    },
                    C::Value,
                    &expression.ty,
                )?;
                match &expression.kind {
                    novarocks_expression_types::ExprKind::FunctionCall { function, .. } => walk
                        .function(
                            BindingOccurrence::Scalar {
                                node: *node_id,
                                definition: id,
                            },
                            function,
                        )?,
                    novarocks_expression_types::ExprKind::Lambda {
                        parameter_types, ..
                    } => {
                        for (ordinal, ty) in parameter_types.iter().enumerate() {
                            walk.value(
                                O::Expression {
                                    node: *node_id,
                                    definition: id,
                                },
                                C::ExpressionLambdaParameter(ordinal),
                                ty,
                            )?;
                        }
                    }
                    novarocks_expression_types::ExprKind::Cast { .. } => walk.emit(
                        O::Expression {
                            node: *node_id,
                            definition: id,
                        },
                        C::CastTarget,
                        PackageTypeSource::Carrier,
                    )?,
                    novarocks_expression_types::ExprKind::Value(_)
                    | novarocks_expression_types::ExprKind::Let { .. }
                    | novarocks_expression_types::ExprKind::LambdaParameter { .. }
                    | novarocks_expression_types::ExprKind::Constant(_)
                    | novarocks_expression_types::ExprKind::Conjunction { .. }
                    | novarocks_expression_types::ExprKind::Disjunction { .. }
                    | novarocks_expression_types::ExprKind::IsNull { .. }
                    | novarocks_expression_types::ExprKind::Case { .. } => {}
                }
                walk.completed()?;
            }
        }
        walk.completed()?;
    }
    for (id, node) in fragment.nodes() {
        // The physical owner is the sole Aggregate/TopN GroupedStates author.
        if let Some((_, calls)) = node.kind.aggregate_contract() {
            for (ordinal, call) in calls.iter().enumerate() {
                walk.aggregate(
                    BindingOccurrence::Aggregate {
                        node: *id,
                        ordinal,
                        call: call.id,
                    },
                    &call.binding,
                )?;
                walk.completed()?;
            }
        }
        match &node.kind {
            p::NodeKind::Window(spec)
            | p::NodeKind::RowNumber(p::RowNumberSpec { window: spec, .. }) => {
                for (ordinal, call) in spec.calls.iter().enumerate() {
                    walk.function(
                        BindingOccurrence::Window { node: *id, ordinal },
                        &call.binding,
                    )?;
                    if let Some(binding) = &call.aggregate_binding {
                        walk.aggregate(
                            BindingOccurrence::WindowAggregate { node: *id, ordinal },
                            binding,
                        )?;
                    }
                    walk.completed()?;
                }
            }
            p::NodeKind::Scan { relation, .. } => {
                for (ordinal, field) in relation.schema().iter().enumerate() {
                    walk.value(O::Relation(*id), C::Field(ordinal), &field.ty)?;
                }
            }
            p::NodeKind::TableFunction { function, .. } => {
                let owner = O::Binding(BindingOccurrence::Table(*id));
                walk.arguments(owner, &function.argument_types)?;
                for (ordinal, ty) in function.result_types.iter().enumerate() {
                    walk.value(owner, C::Result(ordinal), ty)?;
                }
            }
            p::NodeKind::TableWriter { target } => {
                for (ordinal, field) in target.target_fields.iter().enumerate() {
                    walk.value(O::WriterTarget(*id), C::Field(ordinal), &field.ty)?;
                    if let Some(storage) = &field.storage_type {
                        walk.value(O::WriterTarget(*id), C::StorageField(ordinal), storage)?;
                    }
                }
                walk.writer_schema(O::WriterOutput(*id), &target.output_schema)?;
                for (ordinal, call) in target.partial_aggregates.iter().enumerate() {
                    walk.aggregate(
                        BindingOccurrence::WriterPartial { node: *id, ordinal },
                        &call.binding,
                    )?;
                    walk.completed()?;
                }
            }
            p::NodeKind::TableFinish(finish) => {
                walk.writer_schema(O::FinishInput(*id), &finish.input_schema)?;
                walk.writer_schema(O::FinishOutput(*id), &finish.output_schema)?;
                for (ordinal, call) in finish.final_aggregates.iter().enumerate() {
                    walk.aggregate(
                        BindingOccurrence::FinishFinal { node: *id, ordinal },
                        &call.binding,
                    )?;
                    walk.completed()?;
                }
            }
            p::NodeKind::ChangeEventExpand { events, .. } => {
                for (event, source) in events.iter().enumerate() {
                    for (assignment, source) in source.assignments.iter().enumerate() {
                        if let Some(declaration) = &source.write_input {
                            let owner = O::ChangeAssignment {
                                node: *id,
                                event,
                                assignment,
                            };
                            walk.value(owner, C::WriteInput, &declaration.input)?;
                            if let Some(storage) = &declaration.storage {
                                walk.value(owner, C::Storage, storage)?;
                            }
                        }
                        walk.completed()?;
                    }
                    walk.completed()?;
                }
            }
            p::NodeKind::SystemRelation { output_fields, .. } => {
                for (ordinal, field) in output_fields.iter().enumerate() {
                    walk.emit(
                        O::SystemRelation(*id),
                        C::Field(ordinal),
                        PackageTypeSource::StrictField(field),
                    )?;
                }
            }
            p::NodeKind::Aggregate { .. }
            | p::NodeKind::TopN { .. }
            | p::NodeKind::Filter { .. }
            | p::NodeKind::Project { .. }
            | p::NodeKind::HashJoin { .. }
            | p::NodeKind::NestLoopJoin { .. }
            | p::NodeKind::Sort { .. }
            | p::NodeKind::Limit { .. }
            | p::NodeKind::SetOp { .. }
            | p::NodeKind::Values { .. }
            | p::NodeKind::Repeat { .. }
            | p::NodeKind::GenerateSeries { .. }
            | p::NodeKind::AssertOneRow(_)
            | p::NodeKind::PositionShard(_)
            | p::NodeKind::ContentApply(_)
            | p::NodeKind::RowPattern(_)
            | p::NodeKind::WriteLayoutKey { .. }
            | p::NodeKind::PersistentGroupingHash { .. }
            | p::NodeKind::LocalExchange(_)
            | p::NodeKind::ExchangeSource { .. } => {}
        }
        walk.completed()?;
    }
    for (ordinal, cut) in package.cuts().inbound.iter().enumerate() {
        let owner = O::Cut {
            direction: CutDirection::Inbound,
            ordinal,
            edge: cut.edge,
        };
        for (ordinal, import) in cut.imports.iter().enumerate() {
            walk.value(owner, C::CutImport(ordinal), &import.source.ty)?;
        }
        if let p::ExchangePayloadContract::WriterResults(result) = &cut.payload {
            for (ordinal, field) in result.fields.iter().enumerate() {
                walk.value(owner, C::CutWriterResult(ordinal), &field.ty)?;
            }
            walk.completed()?;
        }
        walk.completed()?;
    }
    for (ordinal, cut) in package.cuts().outbound.iter().enumerate() {
        let owner = O::Cut {
            direction: CutDirection::Outbound,
            ordinal,
            edge: cut.edge,
        };
        for (ordinal, value) in cut.projection.iter().enumerate() {
            walk.value(owner, C::CutProjection(ordinal), &value.ty)?;
        }
        for (ordinal, import) in cut.destination_imports.iter().enumerate() {
            walk.value(owner, C::CutDestinationImport(ordinal), &import.source.ty)?;
        }
        if let p::ExchangePayloadContract::WriterResults(result) = &cut.payload {
            for (ordinal, field) in result.fields.iter().enumerate() {
                walk.value(owner, C::CutWriterResult(ordinal), &field.ty)?;
            }
            walk.completed()?;
        }
        walk.completed()?;
    }
    for (ordinal, filter) in package.cuts().runtime_filters.iter().enumerate() {
        let ty = match &filter.domain {
            p::RuntimeFilterDomain::Membership { ty, .. } => ty,
            p::RuntimeFilterDomain::Ordered { key, .. } => &key.ty,
        };
        walk.value(
            O::RuntimeFilter {
                ordinal,
                id: filter.id,
            },
            C::Value,
            ty,
        )?;
        walk.completed()?;
    }
    for (id, pool) in package.constants().entries() {
        walk.value(O::Constant(*id), C::Value, pool.value_type())?;
        walk.emit(
            O::Constant(*id),
            C::ConstantField,
            PackageTypeSource::SourceField(pool.field_ref()),
        )?;
        walk.completed()?;
    }
    for node in fragment.nodes().values() {
        if let Some(unit) = &node.expressions {
            for (definition, request) in unit.requests() {
                walk.request(
                    O::Request(RequestAddress::Unit {
                        node: node.id,
                        definition: *definition,
                    }),
                    request,
                )?;
            }
        }
        walk.completed()?;
    }
    for (definition, request) in fragment.call_requests().entries() {
        walk.request(O::Request(RequestAddress::Relation(*definition)), request)?;
    }
    if let Some(result) = package.result() {
        for (ordinal, field) in result.fields.iter().enumerate() {
            walk.value(O::Result, C::Field(ordinal), &field.ty)?;
        }
        walk.completed()?;
    }
    for (node, scan) in package.scans() {
        let public = scan.public_facts();
        let (Some(execution), Some(source)) =
            (public.execution_schema(), public.source_schema_facts())
        else {
            walk.emit(
                O::Scan(*node),
                C::Value,
                PackageTypeSource::MissingReadSchema,
            )?;
            continue;
        };
        for (ordinal, (field, value)) in execution
            .schema()
            .fields()
            .iter()
            .zip(execution.bindings())
            .enumerate()
        {
            walk.value(O::Scan(*node), C::ScanExecutionValue(ordinal), value)?;
            walk.emit(
                O::Scan(*node),
                C::Field(ordinal),
                PackageTypeSource::ExecutionField { field, value },
            )?;
        }
        for (ordinal, field) in source.shape().schema().fields().iter().enumerate() {
            walk.emit(
                O::Scan(*node),
                C::ScanSourceField(ordinal),
                PackageTypeSource::StrictField(field),
            )?;
        }
        walk.completed()?;
    }
    for (node, recipe) in package.writes() {
        use WriterTypeRootRole as R;
        match recipe.input() {
            ConnectorWriteInputShape::Data { fields } => {
                walk.writer_fields(*node, recipe, R::Data, fields)?
            }
            ConnectorWriteInputShape::RowLineage {
                data_fields,
                row_identity_fields,
            } => {
                walk.writer_fields(*node, recipe, R::RowLineageData, data_fields)?;
                walk.writer_fields(*node, recipe, R::RowLineageIdentity, row_identity_fields)?;
            }
            ConnectorWriteInputShape::PositionDelete {
                identity_fields,
                partition_source_fields,
            } => {
                walk.writer_fields(*node, recipe, R::PositionDeleteIdentity, identity_fields)?;
                walk.writer_fields(
                    *node,
                    recipe,
                    R::PositionDeletePartition,
                    partition_source_fields,
                )?;
            }
            ConnectorWriteInputShape::DeletionVector {
                identity_fields,
                partition_source_fields,
            } => {
                walk.writer_fields(*node, recipe, R::DeletionVectorIdentity, identity_fields)?;
                walk.writer_fields(
                    *node,
                    recipe,
                    R::DeletionVectorPartition,
                    partition_source_fields,
                )?;
            }
            ConnectorWriteInputShape::EqualityDelete { equality_fields } => {
                walk.writer_fields(*node, recipe, R::EqualityDelete, equality_fields)?
            }
        }
        walk.completed()?;
    }
    Ok(())
}

#[cfg(test)]
mod tests;
