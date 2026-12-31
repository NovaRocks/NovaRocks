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

//! Direct SQL physical-plan lowering into the final physical-plan contract.
//!
//! This visitor deliberately consumes SQL's planner-private physical tree. It
//! never accepts the legacy sealed distributed representation, so extending
//! operator coverage cannot accidentally turn that carrier into a second plan
//! authority.

#![allow(dead_code)]

#[cfg(test)]
use novarocks_physical_plan::{WindowBound as ContractWindowBound, WindowFrameUnits};
mod constant_emission;
mod grouped_topn;
mod neutral_requests;
mod nullable_transaction;
mod scalar_emission;
mod standalone_scalar;
#[cfg(novarocks_dev_controls)]
pub(crate) use standalone_scalar::lower_standalone_scalar_unit;
pub(crate) use standalone_scalar::{StandaloneScalarEmission, lower_required_constant_unit};
mod scalar_nullability;
mod unit_authorship;
#[cfg(test)]
pub(super) use unit_authorship::package_author_error;

#[cfg(test)]
pub(super) mod original_emission_test_observer;

#[cfg(test)]
pub(super) use neutral_requests::transfer_component_request_for_test;

// Design: ADR-0353 (docs/adr/ADR-0353-check-rewrite-semantics-at-plan-construction.md)

use crate::column_value_type::ColumnValueType;
use novarocks_expression_types::{RootOrdinal, RootScope};
use novarocks_scalar_types::EvaluationDemand;
use std::sync::Arc;

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

use arrow::datatypes::DataType;
use novarocks_connector_api::connector::write_stack::{
    ConnectorWriteLayoutPreference, RootWriteResultSchema,
};
use novarocks_connector_types::ConnectorReadRelationKind;
use novarocks_connector_types::ConnectorWriteLayoutRecipeDraft;
use novarocks_connector_types::WriteTargetOrdinal;
use novarocks_physical_plan::ConnectorReadOccurrenceId;
use novarocks_scalar_types::{
    CompileCheckpoints, CompileControlError, CompilePhase, OrderedComparisonAlgorithm,
    PartitionCountParameterId, PartitionHashAlgorithm, PartitionSpaceId, PureCompileControl,
    RowPatternSource, SemanticParameterId, SemanticParameterValue, SemanticParameters,
};
use sha2::{Digest, Sha256};
use {
    novarocks_expression_types::{BoundFunction, ExprKind as ContractExprKind},
    novarocks_physical_plan::{
        AggregateBinding, AggregateCall as ContractAggregateCall, AggregateCallId,
        AggregateGrouping, AggregatePhase, BoundTableFunction, BucketOrdinalDomainProof,
        BuildError, ChangeEventSpec, ChangeStreamRoute as ContractChangeStreamRoute,
        ConnectorReadReference, DataRelation, Distribution, Edge, EdgeDestination, EdgeId,
        EdgeKind, EdgePartitioning, EdgeSource, ExprId, Fragment, FragmentBuilder, FragmentId,
        FragmentSink, FunctionArgumentType, GroupingOutput, HashDefinition, HashPartitionScheme,
        JoinDistribution as ContractJoinDistribution, JoinKey, JoinKind as ContractJoinKind,
        JoinSide as ContractJoinSide, LimitPhase, LimitSequenceId, MetadataRelation,
        MetadataRelationKind, NestLoopJoinDistribution, NodeId, NodeKind, NullOrdering,
        OrderingKey, OutputPort, PartitionCountDomain, PartitionCountParameter, PartitionTopNType,
        PhysicalProperties, PipelineDopDomain, PlanAnnotation, PlanBuilder, PlanVersionId,
        PositionShardAggregation, PositionShardInput, PositionShardOutput,
        ROOT_WRITE_RESULT_SCHEMA_REVISION, Relation, RelationField, RequiredInputs, ResultField,
        ResultPort, RowCountAssertion, RowCountAssertionSpec, RowMultiplicity, RuntimeFilter,
        RuntimeFilterArtifactCapability, RuntimeFilterConsumer, RuntimeFilterConsumerActivation,
        RuntimeFilterConsumerTarget, RuntimeFilterDomain, RuntimeFilterEndpoint, RuntimeFilterId,
        RuntimeFilterNullSemantics, RuntimeFilterOrderKey, RuntimeFilterPolicy,
        RuntimeFilterProducer, RuntimeFilterProducerTarget, SetOperationKind, SortDirection,
        SortExpr, SortMode, TableFunctionOutput, TopNPhase as ContractTopNPhase,
        ValidationErrorCategory, ValidationErrors, ValueId, ValueOrigin, ValueType,
        WRITER_MULTIPLEX_SCHEMA_REVISION, WindowCallSpec, WindowFrame as ContractWindowFrame,
        WindowSpec, WriterAggregateCall, WriterDerivedKind, WriterFinishSpec, WriterRelationField,
        WriterRelationFieldRole, WriterRelationSchema, WriterStatisticsTarget, WriterTarget,
        WriterTargetField,
    },
};

use super::lowered_draft::{
    AggregateRuntimeDemand, AggregateSourceTarget, AggregateStateEndpoint, AggregateStateLink,
    AggregateStateTransport, CanonicalAggregateOperationalRequest, CanonicalCallOperationalRequest,
    CapturedOperationalSource, EmittedOperationalCall, LoweredAggregateLogicalSource,
    LoweredAggregateSourceEntry, LoweredExpressionSourceEntry, LoweredOperationalChannel,
    LoweredSqlPhysicalDraft, LoweredTableSourceEntry, LoweredWindowSourceEntry,
    SqlExpressionCallKind, SqlLogicalSourceJournal, SqlOperationalChannelRole,
    SqlOperationalProjectionError, project_emitted_call_arguments_observed,
    project_emitted_writer_value_observed, validate_expression_source_entry_observed,
    validate_table_source_entry_observed,
};
use crate::analysis::cte::CteId;
use crate::analysis::{ExprKind, LiteralValue, OutputColumn, TypedExpr};
use crate::binding::{
    AggregateRequestCaptureError, CapturedLogicalCallArguments, LogicalCallArgumentCaptureError,
    SqlFunctionBinding, capture_aggregate_logical_request, capture_logical_call_arguments,
    move_authored_call_arguments_observed,
};
use crate::column_id::ColumnId;
use crate::compiler::{
    ConnectorBucketPartitionScheme, ConnectorHashPartitionScheme, ConnectorReadRelationNeed,
    FinalizedConnectorRead, FinalizedConnectorReadSet, ProjectedReadDistribution,
    ProjectedReadProperties,
};
use crate::explain::estimates;
use crate::planner::distributed::write::auxiliary::WriterAuxiliaryPlan;
use crate::planner::distributed::write::change_stream::ChangeStreamWriteDagSpec;
use crate::planner::distributed::write::contract::{
    ConnectorWriteInputBinding, FinalizedWriteTargetSet, SqlWritePlanInput,
};
use crate::planner::physical::{
    AggMode, JoinDistribution as SqlJoinDistribution, JoinExecutionMode, PhysicalHashJoinBuildSide,
    PhysicalPlanKind, PhysicalPlanNode, PlanSetOpKind, RedistributeMode, TopNPhase as SqlTopNPhase,
};

const ROOT_FRAGMENT_ID: FragmentId = FragmentId::new(0);

/// Lower the finalized SQL physical tree directly into the immutable contract.
///
/// `version` and `dop_domain` are frozen inputs owned by the caller. This
/// lowering never derives either fact from process state or topology. The
/// covered family includes no-I/O relational nodes, stream redistribution,
/// split TopN, nested-loop joins with proven placement, and set operations.
/// Every other physical operator fails with its concrete kind or missing fact.
pub(crate) fn lower_final_physical_plan(
    plan: &PhysicalPlanNode,
    version: PlanVersionId,
    dop_domain: PipelineDopDomain,
    functions: Arc<dyn crate::compiler::SqlFunctionCatalog>,
    sealed_functions: Arc<novarocks_functions::PureEngineFunctionCatalog>,
    constant_policy: novarocks_constant_types::ConstantValidation,
    control: &dyn PureCompileControl,
) -> Result<LoweredSqlPhysicalDraft, ContractLoweringError> {
    lower_final_physical_plan_inner(
        plan,
        version,
        dop_domain,
        None,
        functions,
        sealed_functions,
        constant_policy,
        control,
    )
}

pub(crate) fn lower_final_physical_plan_with_connector_reads(
    plan: &PhysicalPlanNode,
    version: PlanVersionId,
    dop_domain: PipelineDopDomain,
    reads: FinalizedConnectorReadSet,
    functions: Arc<dyn crate::compiler::SqlFunctionCatalog>,
    sealed_functions: Arc<novarocks_functions::PureEngineFunctionCatalog>,
    constant_policy: novarocks_constant_types::ConstantValidation,
    control: &dyn PureCompileControl,
) -> Result<LoweredSqlPhysicalDraft, ContractLoweringError> {
    lower_final_physical_plan_inner(
        plan,
        version,
        dop_domain,
        Some(reads),
        functions,
        sealed_functions,
        constant_policy,
        control,
    )
}

/// Lower one admitted SQL write directly into the final physical-plan
/// contract. The connector handle is consumed by exact target ordinal here;
/// neither the logical tree nor the legacy distributed-plan carrier can own or
/// reconstruct it.
pub(crate) struct FinalWriteLowering<'a> {
    pub(crate) reads: Option<FinalizedConnectorReadSet>,
    pub(crate) write: SqlWritePlanInput,
    pub(crate) write_target_ordinal: WriteTargetOrdinal,
    pub(crate) auxiliary: &'a WriterAuxiliaryPlan,
    pub(crate) targets: FinalizedWriteTargetSet,
}

pub(crate) fn lower_final_physical_write_plan(
    plan: &PhysicalPlanNode,
    version: PlanVersionId,
    dop_domain: PipelineDopDomain,
    input: FinalWriteLowering<'_>,
    functions: Arc<dyn crate::compiler::SqlFunctionCatalog>,
    sealed_functions: Arc<novarocks_functions::PureEngineFunctionCatalog>,
    constant_policy: novarocks_constant_types::ConstantValidation,
    control: &dyn PureCompileControl,
) -> Result<LoweredSqlPhysicalDraft, ContractLoweringError> {
    let FinalWriteLowering {
        reads,
        write,
        write_target_ordinal,
        auxiliary,
        targets,
    } = require_ordinary_write_input(input)?;
    let visitor = ContractLoweringVisitor::new(
        version,
        dop_domain,
        reads,
        functions,
        sealed_functions,
        constant_policy,
        control,
    )?;
    drive_ordinary_write_emission(
        visitor,
        plan,
        write,
        write_target_ordinal,
        auxiliary,
        targets,
    )
}

fn require_ordinary_write_input(
    input: FinalWriteLowering<'_>,
) -> Result<FinalWriteLowering<'_>, ContractLoweringError> {
    if input.write.position_materialization.is_some() {
        return Err(invalid_write(
            "position materialization requires a change-stream router".into(),
        ));
    }
    Ok(input)
}

fn drive_ordinary_write_emission(
    mut visitor: ContractLoweringVisitor<'_>,
    plan: &PhysicalPlanNode,
    write: SqlWritePlanInput,
    write_target_ordinal: WriteTargetOrdinal,
    auxiliary: &WriterAuxiliaryPlan,
    mut targets: FinalizedWriteTargetSet,
) -> Result<LoweredSqlPhysicalDraft, ContractLoweringError> {
    visitor.input_completion = write.input_completion;
    // A write states the runtime filters it can name, for the same reason a
    // read does: a filter whose probe is not one value of one type is a filter
    // the plan cannot say anything exact about.
    visitor.unstatable_runtime_filters = unstatable_runtime_filters(plan, &mut visitor.work)?;
    let source = visitor.lower_node(plan)?;
    let finish_count_mode = write.finish_count_mode;
    let (source, write) = visitor.lower_ordinary_write_layout(source, write)?;
    // Ordinary writers consume each row once without a relational distribution
    // requirement. Partition affinity, when requested, is carried by the exchange.
    let writer = visitor.lower_table_writer(
        source,
        Distribution::Unconstrained,
        write,
        write_target_ordinal,
        auxiliary,
        targets.take(write_target_ordinal).map_err(invalid_write)?,
    )?;
    targets.ensure_consumed().map_err(invalid_write)?;
    visitor.lower_single_writer_finish(writer, write_target_ordinal, auxiliary, finish_count_mode)
}

pub(crate) struct FinalChangeStreamWriteLowering<'a> {
    pub(crate) input_completion: novarocks_physical_plan::FragmentInputCompletion,
    pub(crate) reads: Option<FinalizedConnectorReadSet>,
    pub(crate) dag: ChangeStreamWriteDagSpec,
    pub(crate) auxiliary: &'a WriterAuxiliaryPlan,
    pub(crate) targets: FinalizedWriteTargetSet,
}

pub(crate) fn lower_final_change_stream_write_plan(
    plan: &PhysicalPlanNode,
    version: PlanVersionId,
    dop_domain: PipelineDopDomain,
    input: FinalChangeStreamWriteLowering<'_>,
    functions: Arc<dyn crate::compiler::SqlFunctionCatalog>,
    sealed_functions: Arc<novarocks_functions::PureEngineFunctionCatalog>,
    constant_policy: novarocks_constant_types::ConstantValidation,
    control: &dyn PureCompileControl,
) -> Result<LoweredSqlPhysicalDraft, ContractLoweringError> {
    lower_final_change_stream_write_plan_with_scope(
        plan,
        version,
        dop_domain,
        input,
        None,
        functions,
        sealed_functions,
        constant_policy,
        control,
    )
}

pub(crate) fn lower_final_change_stream_write_plan_with_scope<'p>(
    plan: &'p PhysicalPlanNode,
    version: PlanVersionId,
    dop_domain: PipelineDopDomain,
    input: FinalChangeStreamWriteLowering<'_>,
    required: Option<crate::planner::physical::required_repair_scope::RetainedRepairScope>,
    functions: Arc<dyn crate::compiler::SqlFunctionCatalog>,
    sealed_functions: Arc<novarocks_functions::PureEngineFunctionCatalog>,
    constant_policy: novarocks_constant_types::ConstantValidation,
    control: &'p dyn PureCompileControl,
) -> Result<LoweredSqlPhysicalDraft, ContractLoweringError> {
    let FinalChangeStreamWriteLowering {
        input_completion,
        reads,
        dag,
        auxiliary,
        mut targets,
    } = input;
    let mut visitor = ContractLoweringVisitor::new(
        version,
        dop_domain,
        reads,
        functions,
        sealed_functions,
        constant_policy,
        control,
    )?;
    visitor.required_repair = required.map(RequiredRepairEmission::new);
    visitor.input_completion = input_completion;
    dag.validate().map_err(invalid_write)?;
    if !matches!(plan.kind, PhysicalPlanKind::ChangeEventExpand(_)) {
        return Err(invalid_write(
            "change-stream router source is not ChangeEventExpand".into(),
        ));
    }
    // A write states the runtime filters it can name, for the same reason a
    // read does: a filter whose probe is not one value of one type is a filter
    // the plan cannot say anything exact about.
    visitor.unstatable_runtime_filters = unstatable_runtime_filters(plan, &mut visitor.work)?;
    let source = visitor.lower_node(plan)?;
    let LoweredChangeStreamWriters {
        writers,
        target_ordinals: ordinals,
        summary,
    } = visitor.lower_change_stream_writers(source, dag, auxiliary, &mut targets)?;
    targets.ensure_consumed().map_err(invalid_write)?;
    visitor.lower_writer_finish(
        writers,
        ordinals,
        auxiliary,
        Some(summary),
        novarocks_physical_plan::FinishCountMode::LogicalChanges,
    )
}

fn lower_final_physical_plan_inner(
    plan: &PhysicalPlanNode,
    version: PlanVersionId,
    dop_domain: PipelineDopDomain,
    reads: Option<FinalizedConnectorReadSet>,
    functions: Arc<dyn crate::compiler::SqlFunctionCatalog>,
    sealed_functions: Arc<novarocks_functions::PureEngineFunctionCatalog>,
    constant_policy: novarocks_constant_types::ConstantValidation,
    control: &dyn PureCompileControl,
) -> Result<LoweredSqlPhysicalDraft, ContractLoweringError> {
    lower_final_physical_plan_inner_with_domains(
        plan,
        version,
        dop_domain,
        reads,
        None,
        functions,
        sealed_functions,
        constant_policy,
        control,
        None,
    )
}

pub(crate) fn lower_final_physical_plan_with_root_semantics(
    plan: &PhysicalPlanNode,
    version: PlanVersionId,
    dop_domain: PipelineDopDomain,
    reads: Option<FinalizedConnectorReadSet>,
    semantics: crate::compiler::root_output::RootOutputSemantics,
    functions: Arc<dyn crate::compiler::SqlFunctionCatalog>,
    sealed_functions: Arc<novarocks_functions::PureEngineFunctionCatalog>,
    constant_policy: novarocks_constant_types::ConstantValidation,
    control: &dyn PureCompileControl,
    display: Option<&mut crate::explain::distributed_json::facts::Facts>,
) -> Result<LoweredSqlPhysicalDraft, ContractLoweringError> {
    lower_final_physical_plan_inner_with_domains(
        plan,
        version,
        dop_domain,
        reads,
        Some(semantics),
        functions,
        sealed_functions,
        constant_policy,
        control,
        display,
    )
}

fn lower_final_physical_plan_inner_with_domains(
    plan: &PhysicalPlanNode,
    version: PlanVersionId,
    dop_domain: PipelineDopDomain,
    reads: Option<FinalizedConnectorReadSet>,
    semantics: Option<crate::compiler::root_output::RootOutputSemantics>,
    functions: Arc<dyn crate::compiler::SqlFunctionCatalog>,
    sealed_functions: Arc<novarocks_functions::PureEngineFunctionCatalog>,
    constant_policy: novarocks_constant_types::ConstantValidation,
    control: &dyn PureCompileControl,
    display: Option<&mut crate::explain::distributed_json::facts::Facts>,
) -> Result<LoweredSqlPhysicalDraft, ContractLoweringError> {
    let domains = semantics
        .as_ref()
        .map(|facts| facts.domains(&plan.output_columns))
        .transpose()
        .map_err(invalid_write)?;
    let mut visitor = ContractLoweringVisitor::new(
        version,
        dop_domain,
        reads,
        functions,
        sealed_functions,
        constant_policy,
        control,
    )?;
    visitor.display = display;
    drive_read_emission(visitor, plan, semantics, domains)
}

fn drive_read_emission(
    mut visitor: ContractLoweringVisitor<'_>,
    plan: &PhysicalPlanNode,
    semantics: Option<crate::compiler::root_output::RootOutputSemantics>,
    domains: Option<Vec<novarocks_physical_plan::ResultValueDomain>>,
) -> Result<LoweredSqlPhysicalDraft, ContractLoweringError> {
    visitor.unstatable_runtime_filters = unstatable_runtime_filters(plan, &mut visitor.work)?;
    if matches!(
        &plan.kind,
        PhysicalPlanKind::ContentApply {
            verify_only: true,
            ..
        }
    ) {
        return visitor.lower_delete_verification_root(plan);
    }
    let root = visitor.lower_node(plan)?;

    // What the statement delivers is the type each value actually carries,
    // not the type the statement was analyzed to expect: a plan's nullability
    // widens on the way out, and the client is told what arrives.
    let result_types = root
        .output
        .iter()
        .map(|value| visitor.value_declared_type(*value))
        .collect::<Result<Vec<_>, _>>()?;
    visitor.work.flush()?;
    let mut result_fields = result_fields(
        plan,
        &root.output,
        &result_types,
        &root.display_names,
        visitor.control,
    )?;
    if let Some(semantics) = &semantics {
        let names = semantics
            .field_names(&plan.output_columns)
            .map_err(invalid_write)?;
        for (ordinal, (field, name)) in result_fields.iter_mut().zip(names).enumerate() {
            field.alias = Some(
                name.clone()
                    .unwrap_or_else(|| format!("_col{ordinal}"))
                    .into(),
            );
        }
    }
    if let Some(domains) = &domains {
        if domains.len() != result_fields.len() {
            return Err(invalid_write("root semantic field count differs".into()));
        }
        for (field, domain) in result_fields.iter().zip(domains) {
            if !domain.matches_storage(field.ty.data_type()) {
                return Err(invalid_write("root semantic field storage differs".into()));
            }
            if field.domain != *domain {
                return Err(invalid_write(
                    "root semantic field logical type differs".into(),
                ));
            }
        }
    }
    let result_output = OutputPort {
        node: root.node,
        columns: root.output.clone(),
    };
    let result_port = ResultPort {
        fragment: root.fragment,
        output: result_output,
        fields: result_fields,
    };
    visitor.complete_fragment(root.fragment, root.node, FragmentSink::Result)?;
    visitor.finish_draft(result_port)
}

mod required_repair_emission;

use required_repair_emission::RequiredRepairEmission;

struct ContractLoweringVisitor<'a> {
    /// SQL JSON EXPLAIN collects here and fails when a fact is refused.
    display: Option<&'a mut crate::explain::distributed_json::facts::Facts>,
    /// Every other plan collects here for the statement detail. A refused
    /// fact is left out.
    detail: crate::explain::distributed_json::facts::Facts,
    #[cfg(test)]
    original_emission_observer:
        Option<&'a mut dyn original_emission_test_observer::OriginalEmissionObserver>,
    constant_policy: novarocks_constant_types::ConstantValidation,
    semantic_parameters: BTreeMap<SemanticParameterId, SemanticParameterValue>,
    functions: Arc<dyn crate::compiler::SqlFunctionCatalog>,
    sealed_functions: Arc<novarocks_functions::PureEngineFunctionCatalog>,
    control: &'a dyn PureCompileControl,
    work: CompileCheckpoints<'a>,
    current_fragment: FragmentId,
    required_repair: Option<RequiredRepairEmission>,
    delete_verification: Option<(FragmentId, novarocks_physical_plan::SummaryOutput)>,
    input_completion: novarocks_physical_plan::FragmentInputCompletion,
    next_fragment: u32,
    constant_emission: constant_emission::SqlConstantEmission,
    /// The one hash partition space each destination fragment receives in.
    exchange_hash_schemes: BTreeMap<FragmentId, HashPartitionScheme>,
    write_stage_placements: BTreeMap<FragmentId, novarocks_physical_plan::StagePlacementPolicy>,
    next_limit_sequence: u32,
    next_aggregate_call: u32,
    /// Whether the innermost final TopN includes grouped-state pruning.
    pending_topn: Option<bool>,
    /// Runtime filters this plan cannot state, decided once before anything
    /// is lowered so that a filter's producer and its consumer make the same
    /// decision wherever each of them is reached.
    unstatable_runtime_filters: BTreeSet<i32>,
    /// The innermost lambda whose body is being lowered, and which parameter
    /// each of its bound names stands at. Every expression built while this
    /// is set belongs to that lambda's scope.
    /// The lambdas open at this point, outermost first.
    lambda_scope: Vec<LoweringLambdaScope>,
    fragments: BTreeMap<FragmentId, FragmentBuilder>,
    // Construction order preserves the original per-fragment nullable pass;
    // addresses remain node-local and never form another expression arena.
    definition_order: BTreeMap<FragmentId, NullableConstructionOrder>,
    completions: BTreeMap<FragmentId, (NodeId, FragmentSink)>,
    plan_version: PlanVersionId,
    plan_builder: PlanBuilder,
    call_sources: SqlLogicalSourceJournal,
    connector_partition_definitions: BTreeMap<PartitionSpaceId, ConnectorPartitionDefinition>,
    dop_domain: PipelineDopDomain,
    window_widths: BTreeMap<FragmentId, novarocks_physical_plan::PipelineWidth>,
    connector_reads: Option<FinalizedConnectorReadSet>,
    cte_producers: BTreeMap<CteId, CteProducer>,
    cte_estimates: BTreeMap<FragmentId, super::wait_graph::ProducerEstimate>,
    annotated_nodes: BTreeSet<(FragmentId, NodeId)>,
    /// What each value is already called, so a column keeps one name.
    annotated_values: BTreeMap<(FragmentId, ValueId), String>,
    runtime_filter_builds: BTreeMap<i32, PendingRuntimeFilterBuild>,
    runtime_filter_probes: BTreeMap<i32, Vec<PendingRuntimeFilterProbe>>,
    edges: BTreeMap<EdgeId, Edge>,
}

use super::unit_source::{ScalarDefinitionAddress, ScalarSourceSite, ScalarUnitOwner};

/// Only the original lowering module constructs this same-emission loan.
/// It borrows its exact draft/sealed unit, journal and catalogue; it owns no
/// expression namespace, result plan, resource capacity or fallback path.
pub(super) struct SqlUnitSourceLoan<'a> {
    site: ScalarSourceSite,
    definitions: super::unit_source::UnitDefinitions<'a>,
    constants: &'a novarocks_physical_plan::ConstantPools,
    parameters: &'a SemanticParameters,
    journal: &'a SqlLogicalSourceJournal,
    functions: &'a Arc<dyn crate::compiler::SqlFunctionCatalog>,
}
impl<'a> SqlUnitSourceLoan<'a> {
    pub(super) fn site(&self) -> ScalarSourceSite {
        self.site.clone()
    }
    pub(super) fn owner(&self) -> ScalarUnitOwner {
        self.site.owner()
    }
    pub(super) fn definitions(&self) -> super::unit_source::UnitDefinitions<'a> {
        self.definitions.clone()
    }
    pub(super) const fn constants(&self) -> &'a novarocks_physical_plan::ConstantPools {
        self.constants
    }
    pub(super) const fn parameters(&self) -> &'a SemanticParameters {
        self.parameters
    }
    pub(super) const fn journal(&self) -> &'a SqlLogicalSourceJournal {
        self.journal
    }
    pub(super) const fn functions(&self) -> &'a Arc<dyn crate::compiler::SqlFunctionCatalog> {
        self.functions
    }
    pub(super) fn checked_expression_source_observed(
        &self,
        source: &'a novarocks_expression_types::ExprNode,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<
        super::lowered_draft::CheckedExpressionLogicalSourceEntry<'a>,
        super::lowered_draft::SqlSourceJournalError,
    > {
        super::lowered_draft::check_original_unit_source_observed(self, source, work)
    }
}

/// The original unit and its child-first summaries stay paired through relation
/// preparation. Equal local use/region numbers from another unit do not match.
pub(super) struct NodeExpressionEffects {
    unit: Arc<novarocks_expression_types::BoundExprSet>,
    summaries: BTreeMap<
        novarocks_scalar_types::ExpressionUseId,
        novarocks_functions::ScopedExpressionEffects,
    >,
}
impl NodeExpressionEffects {
    pub(super) fn unit(&self) -> &novarocks_expression_types::BoundExprSet {
        &self.unit
    }
    pub(super) fn summaries(
        &self,
    ) -> &BTreeMap<
        novarocks_scalar_types::ExpressionUseId,
        novarocks_functions::ScopedExpressionEffects,
    > {
        &self.summaries
    }
}

/// This module alone issues the original immutable graph loan while the final
/// call/property publication gate is pending. It is not a completed SQL plan.
pub(super) struct SqlRelationSourceLoan<'a> {
    fragments: &'a BTreeMap<FragmentId, Fragment>,
    constants: &'a novarocks_physical_plan::ConstantPools,
    parameters: &'a SemanticParameters,
    journal: &'a SqlLogicalSourceJournal,
    functions: &'a Arc<dyn crate::compiler::SqlFunctionCatalog>,
}
impl<'a> SqlRelationSourceLoan<'a> {
    pub(super) const fn fragments(&self) -> &'a BTreeMap<FragmentId, Fragment> {
        self.fragments
    }
    pub(super) const fn constants(&self) -> &'a novarocks_physical_plan::ConstantPools {
        self.constants
    }
    pub(super) const fn parameters(&self) -> &'a SemanticParameters {
        self.parameters
    }
    pub(super) const fn journal(&self) -> &'a SqlLogicalSourceJournal {
        self.journal
    }
    pub(super) const fn functions(&self) -> &'a Arc<dyn crate::compiler::SqlFunctionCatalog> {
        self.functions
    }
}

struct CteProducer {
    fragment: FragmentId,
    root: NodeId,
    outputs: BTreeMap<ColumnId, (ValueId, ValueType)>,
    edges: Vec<novarocks_physical_plan::EdgeId>,
}

#[derive(Clone)]
enum PendingRuntimeFilterBuild {
    Join {
        fragment: FragmentId,
        node: NodeId,
        key_ordinal: u32,
        build_side: ContractJoinSide,
        build_value: ValueId,
        probe_column: ColumnId,
        probe_value: ValueId,
        null_semantics: RuntimeFilterNullSemantics,
    },
    AggregateTopN {
        fragment: FragmentId,
        node: NodeId,
        group_key_ordinal: u32,
        input_value: ValueId,
        limit: u32,
        direction: SortDirection,
        null_ordering: NullOrdering,
    },
    ContentDemand {
        fragment: FragmentId,
        node: NodeId,
        content_ordinal: u32,
        weighted: ValueId,
    },
}

#[derive(Clone, Copy)]
struct PendingRuntimeFilterProbe {
    fragment: FragmentId,
    node: NodeId,
    value: ValueId,
    scan_source: bool,
}

enum PendingRuntimeFilterConsumerPlacement {
    Scan(PendingRuntimeFilterProbe),
    JoinProbe,
}

struct PendingRuntimeFilterPlacement {
    producer_fragment: FragmentId,
    consumers: Vec<PendingRuntimeFilterConsumerPlacement>,
}

/// One placement policy authors both fragment references and final endpoints.
/// Non-scan legacy occurrences only request the producer Join's probe endpoint.
fn runtime_filter_placement(
    legacy_id: i32,
    build: &PendingRuntimeFilterBuild,
    probes: &[PendingRuntimeFilterProbe],
) -> Result<PendingRuntimeFilterPlacement, ContractLoweringError> {
    let (producer_fragment, join) = match build {
        PendingRuntimeFilterBuild::Join { fragment, .. } => (*fragment, true),
        PendingRuntimeFilterBuild::AggregateTopN { fragment, .. } => (*fragment, false),
        PendingRuntimeFilterBuild::ContentDemand { fragment, .. } => (*fragment, false),
    };
    let mut consumers = Vec::new();
    let mut seen = BTreeSet::new();
    let mut needs_join = false;
    for probe in probes {
        if probe.scan_source {
            if seen.insert((probe.fragment, probe.node, probe.value)) {
                consumers.push(PendingRuntimeFilterConsumerPlacement::Scan(*probe));
            }
        } else if join {
            needs_join = true;
        } else {
            return Err(ContractLoweringError::InvalidRuntimeFilter {
                id: legacy_id,
                detail: "Aggregate TopN consumer is not an exact scan source".to_string(),
            });
        }
    }
    if join && (needs_join || consumers.is_empty()) {
        consumers.push(PendingRuntimeFilterConsumerPlacement::JoinProbe);
    }
    Ok(PendingRuntimeFilterPlacement {
        producer_fragment,
        consumers,
    })
}

/// The plan identity of one runtime filter the placement numbered.
///
/// Placement numbers its filters from zero within one statement. A plan's
/// runtime filter identity is the channel a deployment addresses, and zero is
/// reserved there so an absent wire field cannot read back as a real channel,
/// so the plan's space starts where placement's zero lands.
fn runtime_filter_id(id: i32) -> Result<RuntimeFilterId, ContractLoweringError> {
    u32::try_from(id)
        .ok()
        .and_then(|id| id.checked_add(1))
        .map(RuntimeFilterId::new)
        .ok_or_else(|| ContractLoweringError::InvalidRuntimeFilter {
            id,
            detail: "identity is negative or exhausts the plan identity space".to_string(),
        })
}

fn direct_expression_value(
    fragment: &Fragment,
    node: NodeId,
    root: RootOrdinal,
) -> Option<ValueId> {
    novarocks_physical_plan::expression_value(fragment, node, root)
}

fn materialize_runtime_filter(
    legacy_id: i32,
    build: &PendingRuntimeFilterBuild,
    probes: &[PendingRuntimeFilterProbe],
    fragments: &BTreeMap<FragmentId, Fragment>,
    parents: &BTreeMap<(FragmentId, NodeId), NodeId>,
    work: &mut CompileCheckpoints<'_>,
) -> Result<RuntimeFilter, ContractLoweringError> {
    let id = runtime_filter_id(legacy_id)?;
    let placement = runtime_filter_placement(legacy_id, build, probes)?;
    let policy = RuntimeFilterPolicy {
        max_contribution_bytes: match build {
            PendingRuntimeFilterBuild::Join { .. } => {
                crate::planner::distributed::RUNTIME_FILTER_TASK_RESULT_BYTES
            }
            PendingRuntimeFilterBuild::ContentDemand { .. }
            | PendingRuntimeFilterBuild::AggregateTopN { .. } => 1024,
        },
        max_artifact_bytes: match build {
            PendingRuntimeFilterBuild::Join { .. } => {
                crate::planner::distributed::JOIN_MEMBERSHIP_ARTIFACT_BYTES
            }
            PendingRuntimeFilterBuild::ContentDemand { .. }
            | PendingRuntimeFilterBuild::AggregateTopN { .. } => {
                crate::planner::distributed::RUNTIME_FILTER_ARTIFACT_BYTES
            }
        },
    };
    let invalid = |detail: String| ContractLoweringError::InvalidRuntimeFilter {
        id: legacy_id,
        detail,
    };

    match build {
        PendingRuntimeFilterBuild::ContentDemand {
            fragment,
            node,
            content_ordinal,
            weighted,
        } => {
            let [PendingRuntimeFilterConsumerPlacement::Scan(target)] =
                placement.consumers.as_slice()
            else {
                return Err(invalid(
                    "content demand has no exact target scan field".into(),
                ));
            };
            let producer = &fragments[fragment];
            Ok(RuntimeFilter {
                id,
                domain: RuntimeFilterDomain::Membership {
                    ty: producer.values()[weighted].ty.clone(),
                    null_semantics: RuntimeFilterNullSemantics::NullSafeEqual,
                },
                producer: RuntimeFilterProducer {
                    endpoint: RuntimeFilterEndpoint {
                        fragment: *fragment,
                        node: *node,
                        values: Box::new([*weighted]),
                    },
                    apply_point: novarocks_physical_plan::RuntimeFilterApplyPoint::NodeInput {
                        input_ordinal: 0,
                    },
                    target: RuntimeFilterProducerTarget::ContentDemand {
                        content_ordinal: *content_ordinal,
                    },
                },
                consumers: Box::new([RuntimeFilterConsumer {
                    endpoint: RuntimeFilterEndpoint {
                        fragment: target.fragment,
                        node: target.node,
                        values: Box::new([target.value]),
                    },
                    apply_point: novarocks_physical_plan::RuntimeFilterApplyPoint::ScanSource,
                    capabilities: Box::new([
                        RuntimeFilterArtifactCapability::Membership,
                        RuntimeFilterArtifactCapability::EmptyDomain,
                    ]),
                    activation: RuntimeFilterConsumerActivation::BlockingSnapshot,
                    target: RuntimeFilterConsumerTarget::ContentDemandScan,
                }]),
                policy,
            })
        }
        PendingRuntimeFilterBuild::Join {
            fragment,
            node,
            key_ordinal,
            build_side,
            build_value,
            probe_value,
            null_semantics,
            ..
        } => {
            let producer_fragment = fragments
                .get(fragment)
                .ok_or_else(|| invalid("producer fragment is absent".to_string()))?;
            let mut consumers = Vec::new();
            for consumer in &placement.consumers {
                let PendingRuntimeFilterConsumerPlacement::Scan(probe) = consumer else {
                    continue;
                };
                work.step()?;
                consumers.push(RuntimeFilterConsumer {
                    endpoint: RuntimeFilterEndpoint {
                        fragment: probe.fragment,
                        node: probe.node,
                        values: Box::from([probe.value]),
                    },
                    apply_point: novarocks_physical_plan::RuntimeFilterApplyPoint::ScanSource,
                    capabilities: Box::from([
                        RuntimeFilterArtifactCapability::Membership,
                        RuntimeFilterArtifactCapability::EmptyDomain,
                    ]),
                    activation: RuntimeFilterConsumerActivation::BlockingSnapshot,
                    target: RuntimeFilterConsumerTarget::ScanField,
                });
            }
            if placement.consumers.iter().any(|consumer| {
                matches!(consumer, PendingRuntimeFilterConsumerPlacement::JoinProbe)
            }) {
                consumers.push(RuntimeFilterConsumer {
                    endpoint: RuntimeFilterEndpoint {
                        fragment: *fragment,
                        node: *node,
                        values: Box::from([*probe_value]),
                    },
                    apply_point: novarocks_physical_plan::RuntimeFilterApplyPoint::NodeInput {
                        input_ordinal: build_side.opposite().input_ordinal(),
                    },
                    capabilities: Box::from([
                        RuntimeFilterArtifactCapability::Membership,
                        RuntimeFilterArtifactCapability::EmptyDomain,
                    ]),
                    activation: RuntimeFilterConsumerActivation::BlockingSnapshot,
                    target: RuntimeFilterConsumerTarget::JoinProbeKey,
                });
            }
            let ty = producer_fragment
                .values()
                .get(build_value)
                .ok_or_else(|| invalid("producer ValueId is absent".to_string()))?
                .ty
                .clone();
            Ok(RuntimeFilter {
                id,
                domain: RuntimeFilterDomain::Membership {
                    ty,
                    null_semantics: *null_semantics,
                },
                producer: RuntimeFilterProducer {
                    endpoint: RuntimeFilterEndpoint {
                        fragment: *fragment,
                        node: *node,
                        values: Box::from([*build_value]),
                    },
                    apply_point: novarocks_physical_plan::RuntimeFilterApplyPoint::NodeInput {
                        input_ordinal: build_side.input_ordinal(),
                    },
                    target: RuntimeFilterProducerTarget::JoinBuildKey {
                        key_ordinal: *key_ordinal,
                    },
                },
                consumers: consumers.into_boxed_slice(),
                policy,
            })
        }
        PendingRuntimeFilterBuild::AggregateTopN {
            fragment,
            node,
            group_key_ordinal,
            input_value,
            limit,
            direction,
            null_ordering,
        } => {
            let producer_fragment = fragments
                .get(fragment)
                .ok_or_else(|| invalid("producer fragment is absent".to_string()))?;
            let aggregate = producer_fragment
                .nodes()
                .get(node)
                .ok_or_else(|| invalid("producer aggregate is absent".to_string()))?;
            let NodeKind::Aggregate { group_by, .. } = &aggregate.kind else {
                return Err(invalid("producer node is not an aggregate".to_string()));
            };
            let group_output = group_by
                .get(usize::try_from(*group_key_ordinal).unwrap_or(usize::MAX))
                .map(|(_, output)| *output)
                .ok_or_else(|| invalid("producer aggregate group key is absent".to_string()))?;
            let candidate = parents
                .get(&(*fragment, *node))
                .and_then(|id| producer_fragment.nodes().get(id))
                .ok_or_else(|| {
                    invalid("Aggregate TopN producer lacks a partial TopN parent".into())
                })?;
            let NodeKind::TopN {
                order_by,
                limit: frozen_limit,
                offset,
                phase,
                reduction,
            } = &candidate.kind
            else {
                return Err(invalid(
                    "Aggregate TopN parent differs from its producer".into(),
                ));
            };
            if candidate.inputs.as_ref() != [*node]
                || !matches!(phase, ContractTopNPhase::Partial)
                || order_by.len() != 1
                || direct_expression_value(producer_fragment, candidate.id, order_by[0].expr)
                    != Some(group_output)
                || *frozen_limit != u64::from(*limit)
                || *offset != 0
                || order_by[0].direction != *direction
                || order_by[0].null_ordering != *null_ordering
            {
                return Err(invalid(
                    "Aggregate TopN parent differs from its producer".into(),
                ));
            }
            let parent_matches = match reduction {
                novarocks_physical_plan::TopNReduction::Rows => true,
                novarocks_physical_plan::TopNReduction::RowsWithTies => false,
                novarocks_physical_plan::TopNReduction::GroupedStates { .. } => {
                    novarocks_physical_plan::aggregate_topn_grouped_parent_matches_observed(
                        producer_fragment,
                        aggregate,
                        candidate,
                        work,
                    )?
                }
            };
            if !parent_matches {
                return Err(invalid(
                    "Aggregate TopN parent has different group states".into(),
                ));
            }
            work.flush()?;
            let mut consumers = Vec::new();
            for consumer in &placement.consumers {
                let PendingRuntimeFilterConsumerPlacement::Scan(probe) = consumer else {
                    unreachable!("Aggregate TopN placement accepts only scan endpoints")
                };
                work.step()?;
                consumers.push(RuntimeFilterConsumer {
                    endpoint: RuntimeFilterEndpoint {
                        fragment: probe.fragment,
                        node: probe.node,
                        values: Box::from([probe.value]),
                    },
                    apply_point: novarocks_physical_plan::RuntimeFilterApplyPoint::ScanSource,
                    capabilities: Box::from([RuntimeFilterArtifactCapability::OrderedRange]),
                    activation: RuntimeFilterConsumerActivation::NonBlockingLive {
                        late_apply: novarocks_physical_plan::LateApplyGranularity::Batch,
                    },
                    target: RuntimeFilterConsumerTarget::AggregateTopNScan,
                });
            }
            let ty = producer_fragment
                .values()
                .get(input_value)
                .ok_or_else(|| invalid("Aggregate TopN producer ValueId is absent".to_string()))?
                .ty
                .clone();
            Ok(RuntimeFilter {
                id,
                domain: RuntimeFilterDomain::Ordered {
                    key: RuntimeFilterOrderKey {
                        ty,
                        direction: *direction,
                        null_ordering: *null_ordering,
                    },
                    inclusive: true,
                    comparator: OrderedComparisonAlgorithm::ScalarOrderV1,
                },
                producer: RuntimeFilterProducer {
                    endpoint: RuntimeFilterEndpoint {
                        fragment: *fragment,
                        node: *node,
                        values: Box::from([*input_value]),
                    },
                    apply_point: novarocks_physical_plan::RuntimeFilterApplyPoint::NodeInput {
                        input_ordinal: 0,
                    },
                    target: RuntimeFilterProducerTarget::AggregateTopNKey {
                        group_key_ordinal: *group_key_ordinal,
                        topn: candidate.id,
                        phase: *phase,
                        order_key_ordinal: 0,
                        limit: u64::from(*limit),
                        offset: 0,
                        direction: *direction,
                        null_ordering: *null_ordering,
                    },
                },
                consumers: consumers.into_boxed_slice(),
                policy,
            })
        }
    }
}

fn wait_graph_error(error: super::wait_graph::WaitGraphError) -> ContractLoweringError {
    match error {
        super::wait_graph::WaitGraphError::Control(cause) => ContractLoweringError::Control(cause),
        other => ContractLoweringError::InvalidWaitGraph {
            detail: other.to_string(),
        },
    }
}

#[cfg(test)]
fn resolve_runtime_filter_activations(
    filters: &mut [RuntimeFilter],
    fragments: &BTreeMap<FragmentId, Fragment>,
    edges: &BTreeMap<EdgeId, Edge>,
) -> Result<(), ContractLoweringError> {
    let control = crate::compiler::SqlCompileControl::unbounded();
    let mut work = CompileCheckpoints::try_new(&control, CompilePhase::Validate)?;
    let result = resolve_waits_observed(
        filters,
        fragments,
        &mut edges.clone(),
        &BTreeMap::new(),
        &mut work,
    )
    .map(|_| ());
    work.finish_result(result, ContractLoweringError::Control)
}

/// Freeze optional filter activation and exact CTE delivery together before
/// publishing the completed edges.
fn resolve_waits_observed(
    filters: &mut [RuntimeFilter],
    fragments: &BTreeMap<FragmentId, Fragment>,
    edges: &mut BTreeMap<EdgeId, Edge>,
    estimates: &BTreeMap<FragmentId, super::wait_graph::ProducerEstimate>,
    work: &mut CompileCheckpoints<'_>,
) -> Result<Vec<PlanAnnotation>, ContractLoweringError> {
    let mut graph =
        super::wait_graph::WaitGraph::build_observed(fragments, edges, filters.iter(), work)
            .map_err(wait_graph_error)?;
    let mut choices = super::wait_graph::RetainedCteChoices::new(fragments, edges, estimates);
    let resolution = graph
        .resolve_cte_waits_observed(work, |witness, candidates, work| {
            choices.select(witness, candidates, work)
        })
        .map_err(wait_graph_error)?;
    if let Some(witness) = &resolution.remaining_cycle {
        return Err(ContractLoweringError::UnsupportedWaitCycle(
            crate::compiler::StructuralWaitCycle::new(
                novarocks_failure_types::BoundedDetail::truncating_display(format_args!(
                    "structural wait cycle has no eligible retained CTE edge: {witness:?}"
                ))
                .into_string(),
            ),
        ));
    }
    let annotations = choices
        .annotations(&resolution.retained, work)
        .map_err(wait_graph_error)?;
    for edge in resolution.retained.keys() {
        work.step()?;
        edges.get_mut(edge).expect("selected original edge").kind =
            EdgeKind::CteMulticast(novarocks_physical_plan::CteDeliveryMode::Retained);
    }
    let mut filter_indices = BTreeMap::new();
    for (ordinal, filter) in filters.iter().enumerate() {
        work.step()?;
        filter_indices.insert(filter.id, ordinal);
    }
    for consumer in &resolution.filter_downgrades {
        work.step()?;
        let filter = &mut filters[filter_indices[&consumer.filter]];
        filter.consumers[consumer.ordinal].activation =
            RuntimeFilterConsumerActivation::StartUnfilteredThenApplyComplete {
                late_apply: novarocks_physical_plan::LateApplyGranularity::Batch,
            };
    }
    work.flush()?;
    Ok(annotations)
}

impl<'a> ContractLoweringVisitor<'a> {
    fn scalar_emission(&mut self, owner: NodeId) -> scalar_emission::ScalarEmission<'_, 'a> {
        self.scalar_emission_at(self.current_fragment, owner)
    }

    fn scalar_emission_at(
        &mut self,
        fragment: FragmentId,
        owner: NodeId,
    ) -> scalar_emission::ScalarEmission<'_, 'a> {
        scalar_emission::ScalarEmission {
            constant_policy: self.constant_policy,
            parameters: &mut self.semantic_parameters,
            functions: &self.functions,
            control: self.control,
            work: &mut self.work,
            constant_emission: &mut self.constant_emission,
            lambda_scope: &mut self.lambda_scope,
            local_scope: Vec::new(),
            storage: scalar_emission::ScalarStorage::Node(scalar_emission::NodeScalarStorage {
                fragment_id: fragment,
                node: owner,
                fragment: self
                    .fragments
                    .get_mut(&fragment)
                    .expect("the current fragment is allocated before lowering"),
                order: scalar_emission::NodeScalarOrder::new(self.definition_order.entry(fragment)),
            }),
            call_sources: &mut self.call_sources,
        }
    }

    fn new(
        version: PlanVersionId,
        dop_domain: PipelineDopDomain,
        connector_reads: Option<FinalizedConnectorReadSet>,
        functions: Arc<dyn crate::compiler::SqlFunctionCatalog>,
        sealed_functions: Arc<novarocks_functions::PureEngineFunctionCatalog>,
        constant_policy: novarocks_constant_types::ConstantValidation,
        control: &'a dyn PureCompileControl,
    ) -> Result<Self, ContractLoweringError> {
        let work = CompileCheckpoints::try_new(control, CompilePhase::Validate)?;
        Ok(Self {
            #[cfg(test)]
            original_emission_observer: None,
            constant_policy,
            semantic_parameters: BTreeMap::new(),
            functions,
            sealed_functions,
            control,
            work,
            current_fragment: ROOT_FRAGMENT_ID,
            delete_verification: None,
            input_completion: novarocks_physical_plan::FragmentInputCompletion::MayShortCircuit,
            next_fragment: 1,
            constant_emission: constant_emission::SqlConstantEmission::new(),
            exchange_hash_schemes: BTreeMap::new(),
            write_stage_placements: BTreeMap::new(),
            next_limit_sequence: 1,
            next_aggregate_call: 0,
            pending_topn: None,
            required_repair: None,
            unstatable_runtime_filters: BTreeSet::new(),
            lambda_scope: Vec::new(),
            fragments: BTreeMap::from([(ROOT_FRAGMENT_ID, FragmentBuilder::new(ROOT_FRAGMENT_ID))]),
            definition_order: BTreeMap::new(),
            completions: BTreeMap::new(),
            plan_version: version,
            plan_builder: PlanBuilder::new(version),
            call_sources: SqlLogicalSourceJournal::new(),
            connector_partition_definitions: BTreeMap::new(),
            dop_domain,
            connector_reads,
            window_widths: BTreeMap::new(),
            cte_producers: BTreeMap::new(),
            cte_estimates: BTreeMap::new(),
            display: None,
            detail: Default::default(),
            annotated_nodes: BTreeSet::new(),
            annotated_values: BTreeMap::new(),
            runtime_filter_builds: BTreeMap::new(),
            runtime_filter_probes: BTreeMap::new(),
            edges: BTreeMap::new(),
        })
    }

    /// One admitted statement authors this source for every arithmetic/cast
    /// occurrence, independently of the occurrence's decimal overflow policy.
    fn fragment_mut(&mut self) -> &mut FragmentBuilder {
        self.fragments
            .get_mut(&self.current_fragment)
            .expect("the current fragment is allocated before lowering")
    }

    /// The type a value declares in the fragment that defines it.
    fn value_declared_type_in(
        &mut self,
        fragment: FragmentId,
        value: ValueId,
    ) -> Result<ValueType, ContractLoweringError> {
        self.fragments
            .get_mut(&fragment)
            .and_then(|fragment| fragment.value(value))
            .map(|definition| definition.ty.clone())
            .ok_or(ContractLoweringError::IdentitySpaceExhausted("value"))
    }

    fn attach_runtime_filter_endpoints(&mut self) -> Result<(), ContractLoweringError> {
        let mut attachments = BTreeSet::new();
        for (legacy_id, build) in &self.runtime_filter_builds {
            self.work.step()?;
            let probes = self.runtime_filter_probes.get(legacy_id).ok_or_else(|| {
                ContractLoweringError::InvalidRuntimeFilter {
                    id: *legacy_id,
                    detail: "producer has no static consumer witness".to_string(),
                }
            })?;
            let filter = runtime_filter_id(*legacy_id)?;
            let placement = runtime_filter_placement(*legacy_id, build, probes)?;
            attachments.insert((placement.producer_fragment, filter));
            for consumer in placement.consumers {
                self.work.step()?;
                let fragment = match consumer {
                    PendingRuntimeFilterConsumerPlacement::Scan(probe) => probe.fragment,
                    PendingRuntimeFilterConsumerPlacement::JoinProbe => placement.producer_fragment,
                };
                attachments.insert((fragment, filter));
            }
        }
        if let Some(scope) = &mut self.required_repair {
            let id = self
                .runtime_filter_builds
                .last_key_value()
                .map(|(id, _)| id.checked_add(1))
                .unwrap_or(Some(0))
                .ok_or(ContractLoweringError::IdentitySpaceExhausted(
                    "required scope feedback",
                ))?;
            scope.attach(runtime_filter_id(id)?, &mut attachments)?;
        }
        for (fragment, filter) in attachments {
            self.work.step()?;
            self.fragments
                .get_mut(&fragment)
                .expect("runtime-filter endpoint fragment has been allocated")
                .attach_runtime_filter(filter)?;
        }
        Ok(())
    }

    fn lower_connector_properties(
        &mut self,
        properties: &ProjectedReadProperties,
        read: &ConnectorReadReference,
        values_by_request_ordinal: &BTreeMap<u32, ValueId>,
    ) -> Result<PhysicalProperties, ContractLoweringError> {
        let values = |ordinals: &[u32]| {
            ordinals
                .iter()
                .map(|ordinal| {
                    values_by_request_ordinal.get(ordinal).copied().ok_or(
                        ContractLoweringError::ConnectorRead {
                            detail: format!(
                                "connector property references unknown request ordinal {ordinal}"
                            ),
                        },
                    )
                })
                .collect::<Result<Vec<_>, _>>()
                .map(Vec::into_boxed_slice)
        };
        let distribution = match &properties.distribution {
            ProjectedReadDistribution::Unconstrained => Distribution::Unconstrained,
            ProjectedReadDistribution::Singleton => Distribution::Singleton,
            ProjectedReadDistribution::RoundRobin => Distribution::RoundRobin,
            ProjectedReadDistribution::Hash { keys, scheme } => Distribution::Hash {
                keys: values(keys)?,
                scheme: self.lower_connector_hash_scheme(read, scheme)?,
            },
            ProjectedReadDistribution::BucketShuffle { keys, scheme } => {
                Distribution::BucketShuffle {
                    keys: values(keys)?,
                    scheme: self.lower_connector_bucket_scheme(read, scheme)?,
                }
            }
        };
        let ordering = properties
            .ordering
            .iter()
            .map(|key| {
                Ok(OrderingKey {
                    value: values_by_request_ordinal
                        .get(&key.request_ordinal)
                        .copied()
                        .ok_or(ContractLoweringError::ConnectorRead {
                            detail: format!(
                                "connector ordering references unknown request ordinal {}",
                                key.request_ordinal
                            ),
                        })?,
                    direction: key.direction,
                    null_ordering: key.null_ordering,
                })
            })
            .collect::<Result<Vec<_>, ContractLoweringError>>()?
            .into_boxed_slice();
        Ok(PhysicalProperties {
            local: novarocks_physical_plan::LocalLayout::Unknown,
            distribution,
            row_multiplicity: RowMultiplicity::SingleCopy,
            ordering,
        })
    }

    fn lower_connector_hash_scheme(
        &mut self,
        read: &ConnectorReadReference,
        scheme: &ConnectorHashPartitionScheme,
    ) -> Result<HashPartitionScheme, ContractLoweringError> {
        let space = PartitionSpaceId::try_new(connector_partition_identity_digest(
            b"novarocks.uea5.partition-space.v1",
            self.plan_version,
            read,
            &[scheme.space.as_bytes()],
        ))
        .map_err(|error| ContractLoweringError::InvalidPlanIdentity {
            detail: error.to_string(),
        })?;
        self.register_connector_partition_definition(
            space,
            ConnectorPartitionDefinition::Hash(scheme.clone()),
        )?;
        let count = PartitionCountParameterId::try_new(connector_partition_identity_digest(
            b"novarocks.uea5.partition-count.v1",
            self.plan_version,
            read,
            &[scheme.space.as_bytes(), scheme.count.as_bytes()],
        ))
        .map_err(|error| ContractLoweringError::InvalidPlanIdentity {
            detail: error.to_string(),
        })?;
        Ok(HashPartitionScheme {
            space,
            count: PartitionCountParameter {
                id: count,
                admissible: PartitionCountDomain {
                    min: scheme.admissible.min,
                    max: scheme.admissible.max,
                    requires_power_of_two: scheme.admissible.requires_power_of_two,
                },
            },
            definition: HashDefinition {
                algorithm: scheme.algorithm,
            },
        })
    }

    fn lower_connector_bucket_scheme(
        &mut self,
        read: &ConnectorReadReference,
        scheme: &ConnectorBucketPartitionScheme,
    ) -> Result<novarocks_physical_plan::BucketPartitionScheme, ContractLoweringError> {
        let space = PartitionSpaceId::try_new(connector_partition_identity_digest(
            b"novarocks.uea5.partition-space.v1",
            self.plan_version,
            read,
            &[scheme.space.as_bytes()],
        ))
        .map_err(|error| ContractLoweringError::InvalidPlanIdentity {
            detail: error.to_string(),
        })?;
        self.register_connector_partition_definition(
            space,
            ConnectorPartitionDefinition::Bucket(scheme.clone()),
        )?;
        Ok(novarocks_physical_plan::BucketPartitionScheme {
            space,
            bucket_count: scheme.bucket_count,
            hash: scheme.hash,
            layout: scheme.layout,
            ordinal_domain: BucketOrdinalDomainProof {
                first_ordinal: scheme.ordinal_domain.first_ordinal,
                ordinal_count: scheme.ordinal_domain.ordinal_count,
                evidence_digest: scheme.ordinal_domain.evidence_digest,
            },
        })
    }

    fn register_connector_partition_definition(
        &mut self,
        space: PartitionSpaceId,
        definition: ConnectorPartitionDefinition,
    ) -> Result<(), ContractLoweringError> {
        if let Some(existing) = self.connector_partition_definitions.get(&space) {
            if existing != &definition {
                return Err(ContractLoweringError::ConnectorRead {
                    detail: format!(
                        "connector partition token changes definition within plan space {:?}",
                        space
                    ),
                });
            }
            return Ok(());
        }
        self.connector_partition_definitions
            .insert(space, definition);
        Ok(())
    }

    fn complete_fragment(
        &mut self,
        fragment: FragmentId,
        root: NodeId,
        sink: FragmentSink,
    ) -> Result<(), ContractLoweringError> {
        if self.completions.insert(fragment, (root, sink)).is_some() {
            return Err(ContractLoweringError::DuplicateFragmentCompletion { fragment });
        }
        Ok(())
    }

    fn capture_aggregate_source(
        &mut self,
        source: &crate::binding::AggregateArgumentSource<TypedExpr, crate::analysis::SortItem>,
    ) -> Result<LoweredAggregateLogicalSource, ContractLoweringError> {
        self.work.flush()?;
        let certified = source.logical_parts().is_some();
        self.work.step()?;
        if !certified {
            // Existing structural/manual IR has an explicit missing origin.
            // Retaining it cannot mint a fresh specialization source.
            return Ok(LoweredAggregateLogicalSource::Uncertified);
        }
        let captured =
            capture_aggregate_logical_request(source, self.constant_policy, self.control)?;
        self.work.flush()?;
        let same_revision = source
            .logical_identity()
            .is_some_and(|original| original.same_revision(captured.logical_identity()));
        self.work.step()?;
        if !same_revision {
            return Err(ContractLoweringError::InvalidAggregate {
                detail: "aggregate capture belongs to a different source revision",
            });
        }
        self.work.flush()?;
        let captured = Arc::new(captured);
        self.work.step()?;
        Ok(LoweredAggregateLogicalSource::Captured(captured))
    }

    fn lower_projected_aggregate_input(
        &mut self,
        node: NodeId,
        column: ColumnId,
        visible: &BTreeMap<ColumnId, ValueId>,
    ) -> Result<(ExprId, ValueId), ContractLoweringError> {
        let value = visible
            .get(&column)
            .copied()
            .ok_or(ContractLoweringError::UnknownColumnReference(column))?;
        let ty = self.value_declared_type(value)?;
        let definition = self.add_unscoped_expression(node, ty, ContractExprKind::input(value))?;
        Ok((definition, value))
    }

    fn lower_captured_aggregate_argument(
        &mut self,
        owner: NodeId,
        expression: &TypedExpr,
        ordinal: usize,
        logical: &LoweredAggregateLogicalSource,
        visible: &BTreeMap<ColumnId, ValueId>,
    ) -> Result<ExprId, ContractLoweringError> {
        if matches!(
            expression.kind,
            ExprKind::Literal(_) | ExprKind::Constant(_)
        ) && let Some(captured) = logical.captured()
        {
            let captured_argument = captured.request().arguments.get(ordinal);
            self.work.step()?;
            let novarocks_functions::FunctionArgument::Value {
                constant: Some(value),
                ..
            } = captured_argument.ok_or(ContractLoweringError::InvalidAggregate {
                detail: "captured aggregate argument ordinal is absent",
            })?
            else {
                return Err(ContractLoweringError::InvalidAggregate {
                    detail: "literal aggregate argument has no captured constant source",
                });
            };
            self.work.step()?;
            // Reuse the admitted literal/constant handle. The original
            // factory is not called a second time for physical lowering.
            return self.lower_constant_expression(owner, value, expression_type(expression));
        }
        self.lower_expression(owner, expression, visible)
    }

    fn record_aggregate_source(
        &mut self,
        site: novarocks_physical_plan::PhysicalCallSite,
        entry: LoweredAggregateSourceEntry,
    ) -> Result<(), ContractLoweringError> {
        self.work.flush()?;
        let key = (self.current_fragment, site);
        let duplicate = self.call_sources.entries.contains_key(&key);
        self.work.step()?;
        if duplicate {
            return Err(ContractLoweringError::InvalidAggregate {
                detail: "aggregate source site is duplicated",
            });
        }
        // BTree allocation and retained captured arguments remain original
        // caller admission obligations, not an allocation grant.
        self.call_sources.entries.insert(key, entry);
        self.work.step()?;
        Ok(())
    }

    fn state_source_error(
        error: super::lowered_draft::SqlSourceJournalError,
    ) -> ContractLoweringError {
        match error {
            super::lowered_draft::SqlSourceJournalError::Control(cause) => cause.into(),
            super::lowered_draft::SqlSourceJournalError::InvalidSource(detail) => {
                ContractLoweringError::InvalidAggregate { detail }
            }
            _ => ContractLoweringError::InvalidAggregate {
                detail: "aggregate state source is absent",
            },
        }
    }

    fn state_endpoint(&self, node: NodeId, value: ValueId) -> AggregateStateEndpoint {
        AggregateStateEndpoint {
            fragment: self.current_fragment,
            node,
            value,
        }
    }

    fn record_state_link(
        &mut self,
        links: &mut Vec<AggregateStateLink>,
        source: AggregateStateEndpoint,
        _input_ordinal: usize,
        _mapping_ordinal: usize,
    ) -> Result<bool, ContractLoweringError> {
        let present = self
            .call_sources
            .state_sources
            .contains_observed(source, &mut self.work)
            .map_err(Self::state_source_error)?;
        if !present {
            return Ok(false);
        }
        links
            .len()
            .checked_add(1)
            .ok_or(CompileControlError::ResourceExhausted)?;
        self.work.flush()?;
        links
            .try_reserve(1)
            .map_err(|_| CompileControlError::ResourceExhausted)?;
        links.push(AggregateStateLink {
            #[cfg(test)]
            input_ordinal: checked_ordinal("aggregate state input", _input_ordinal)?,
            #[cfg(test)]
            mapping_ordinal: checked_ordinal("aggregate state mapping", _mapping_ordinal)?,
            source,
        });
        self.work.step()?;
        Ok(true)
    }

    fn record_state_projection(
        &mut self,
        node: NodeId,
        child: &LoweredNode,
        expressions: &[(RootOrdinal, ValueId)],
    ) -> Result<(), ContractLoweringError> {
        let mut grouped: BTreeMap<ValueId, Vec<AggregateStateLink>> = BTreeMap::new();
        for (ordinal, (expression, output)) in expressions.iter().enumerate() {
            self.work.flush()?;
            let source = super::unit_source::UnitDefinitions::from_draft(
                &self.fragments[&self.current_fragment],
                node,
            )
            .root_definition(*expression)
            .map(|actual| actual.kind.input_value());
            self.work.step()?;
            let source = source.ok_or(ContractLoweringError::InvalidAggregate {
                detail: "aggregate state projection expression is absent",
            })?;
            if let Some(value) = source {
                let endpoint = AggregateStateEndpoint {
                    fragment: child.fragment,
                    node: child.node,
                    value,
                };
                if !self
                    .call_sources
                    .state_sources
                    .contains_observed(endpoint, &mut self.work)
                    .map_err(Self::state_source_error)?
                {
                    continue;
                }
                self.work.flush()?;
                let links = grouped.entry(*output).or_default();
                self.work.step()?;
                self.record_state_link(
                    links,
                    AggregateStateEndpoint {
                        fragment: child.fragment,
                        node: child.node,
                        value,
                    },
                    0,
                    ordinal,
                )?;
            }
        }
        for (value, links) in grouped {
            let endpoint = self.state_endpoint(node, value);
            self.call_sources
                .state_sources
                .transport_observed(
                    endpoint,
                    AggregateStateTransport::Project,
                    links,
                    &mut self.work,
                )
                .map_err(Self::state_source_error)?;
        }
        Ok(())
    }

    fn finish_draft(
        mut self,
        result_port: ResultPort,
    ) -> Result<LoweredSqlPhysicalDraft, ContractLoweringError> {
        // The compiled path publishes the guarantee of the same completed value
        // graph. The original NULL transaction owns arithmetic/cast/function
        // policy; the result declaration never reconstructs those rules.
        let transaction = self
            .rebind_unpublished_nullability()
            .and_then(|()| self.computed_result_port(&result_port));
        let computed = match transaction {
            Ok(port) => port,
            Err(ContractLoweringError::Control(cause)) => {
                return Err(ContractLoweringError::Control(cause));
            }
            Err(error) => {
                self.work.finish()?;
                return Err(error);
            }
        };
        let result_declaration =
            super::lowered_draft::SqlResultDeclaration::capture(self.plan_version, result_port);
        let result_port = computed;
        let result: Result<Option<SemanticParameters>, ContractLoweringError> = (|| {
            self.plan_builder.set_result_port(result_port)?;
            self.attach_runtime_filter_endpoints()?;
            let parameters = scalar_emission::freeze_semantic_parameters(std::mem::take(
                &mut self.semantic_parameters,
            ))?;
            #[cfg(test)]
            if let Some(observer) = self.original_emission_observer.take() {
                observer.observe(
                    original_emission_test_observer::OriginalEmissionView {
                        fragments: &self.fragments,
                        journal: &self.call_sources,
                        constants: self.constant_emission.pools(),
                        parameters: &parameters,
                        functions: &self.functions,
                    },
                    &mut self.work,
                )?;
            }
            self.admit_original_definitions(&parameters)?;
            let mut requests = neutral_requests::transfer_neutral_requests_observed(
                &self.call_sources,
                &mut self.work,
                |value, work| {
                    self.constant_emission
                        .register(value, value.value_type(), work)
                },
            )?;
            for &fragment in requests.keys() {
                self.work.step()?;
                if !self.fragments.contains_key(&fragment) {
                    return Err(ContractLoweringError::UnknownFragmentCompletion { fragment });
                }
            }
            let mut node_effects = BTreeMap::new();

            // Project incoming placement facts once under the original control.
            // This temporary index is bounded by the already authored edge set.
            let mut placement_inputs = BTreeMap::<FragmentId, (bool, BTreeSet<FragmentId>)>::new();
            let mut shard_writers = BTreeSet::new();
            self.work.flush()?;
            for edge in self.edges.values() {
                self.work.step()?;
                if matches!(
                    edge.role,
                    novarocks_physical_plan::OutputRole::PositionShards { .. }
                ) {
                    shard_writers.insert(edge.destination.fragment);
                }
                let input = placement_inputs
                    .entry(edge.destination.fragment)
                    .or_default();
                match edge.partitioning.destination {
                    Distribution::Singleton => input.0 = true,
                    Distribution::Hash { .. }
                    | Distribution::ConditionalKey { .. }
                    | Distribution::BucketShuffle { .. } => {
                        input.1.insert(edge.source.fragment);
                    }
                    Distribution::RoundRobin if edge.kind.cte_delivery_mode().is_some() => {
                        input.1.insert(edge.source.fragment);
                    }
                    _ => {}
                }
            }
            self.work.flush()?;
            let mut finished_fragments = BTreeMap::new();
            for (fragment_id, mut builder) in std::mem::take(&mut self.fragments) {
                self.work.step()?;
                let (root, sink) = self.completions.remove(&fragment_id).ok_or(
                    ContractLoweringError::IncompleteFragment {
                        fragment: fragment_id,
                    },
                )?;
                let dop_domain = if shard_writers.contains(&fragment_id) {
                    PipelineDopDomain {
                        min: 1,
                        max: 1,
                        requires_power_of_two: false,
                    }
                } else {
                    self.dop_domain
                };
                let dop_domain = match self.window_widths.get(&fragment_id) {
                    Some(novarocks_physical_plan::PipelineWidth::One) => PipelineDopDomain {
                        max: 1,
                        ..dop_domain
                    },
                    Some(novarocks_physical_plan::PipelineWidth::Many) => PipelineDopDomain {
                        min: dop_domain.min.max(2),
                        ..dop_domain
                    },
                    None => dop_domain,
                };
                let (has_gather, placement_sources) =
                    placement_inputs.remove(&fragment_id).unwrap_or_default();
                let placement = if let Some(placement) =
                    self.write_stage_placements.remove(&fragment_id)
                {
                    if has_gather
                        && !matches!(
                            placement,
                            novarocks_physical_plan::StagePlacementPolicy::Singleton
                        )
                    {
                        return Err(ContractLoweringError::PropertyRequirementUnsatisfied {
                            node: "StagePlacement",
                            detail: "explicit distributed write stage conflicts with a singleton input",
                        });
                    }
                    placement
                } else if matches!(sink, FragmentSink::Result | FragmentSink::RootResult(_))
                    || has_gather
                {
                    novarocks_physical_plan::StagePlacementPolicy::Singleton
                } else if builder.contains_scan() {
                    novarocks_physical_plan::StagePlacementPolicy::ScanWork
                } else if placement_sources.is_empty() {
                    novarocks_physical_plan::StagePlacementPolicy::Singleton
                } else {
                    let mut sources = Vec::new();
                    self.work.flush()?;
                    sources
                        .try_reserve_exact(placement_sources.len())
                        .map_err(|_| CompileControlError::ResourceExhausted)?;
                    for source in placement_sources {
                        self.work.step()?;
                        sources.push(source);
                    }
                    novarocks_physical_plan::StagePlacementPolicy::FollowSources {
                        sources: sources.into_boxed_slice(),
                    }
                };
                let transferred = requests.remove(&fragment_id).unwrap_or_default();
                let authored = self.seal_node_units(&mut builder, &parameters, transferred)?;
                builder.set_input_completion(self.input_completion);
                let fragment =
                    builder.finish_structure(root, sink, dop_domain, self.control, placement)?;
                let fragment =
                    fragment.with_call_requests_observed(authored.relations, self.control)?;
                node_effects.insert(fragment_id, authored.effects);
                finished_fragments.insert(fragment_id, fragment);
            }
            if let Some((&fragment, _)) = self.completions.first_key_value() {
                return Err(ContractLoweringError::UnknownFragmentCompletion { fragment });
            }
            if let Some(reads) = self.connector_reads.take() {
                reads
                    .ensure_consumed()
                    .map_err(|error| ContractLoweringError::ConnectorRead {
                        detail: error.to_string(),
                    })?;
            }
            // The sole physical call visitor proves exact source-journal coverage
            // before the immutable draft can escape. Missing/extra sources are not
            // repaired from a selected signature.
            let mut source_count = 0usize;
            for fragment in finished_fragments.values() {
                novarocks_physical_plan::visit_relational_calls_observed(
                    fragment,
                    &mut self.work,
                    |site, binding, work| {
                        if let novarocks_physical_plan::PhysicalCallBinding::Aggregate(binding) =
                            binding
                        {
                            let entry = self.call_sources.entries.get(&(fragment.id(), site));
                            work.step()?;
                            let entry = entry.ok_or(ContractLoweringError::InvalidAggregate {
                                detail: "actual aggregate call has no lowered source journal entry",
                            })?;
                            if entry.phase != binding.phase {
                                return Err(ContractLoweringError::InvalidAggregate {
                                    detail: "aggregate source journal phase differs from actual call",
                                });
                            }
                            source_count = source_count
                                .checked_add(1)
                                .ok_or(CompileControlError::ResourceExhausted)?;
                            work.step()?;
                        }
                        Ok::<_, ContractLoweringError>(())
                    },
                )?;
            }
            if source_count != self.call_sources.entries.len() {
                return Err(ContractLoweringError::InvalidAggregate {
                    detail: "aggregate source journal has an extra call site",
                });
            }
            // Check retained source authors first. The mandatory static request
            // attachment below separately closes every actual call definition,
            // including definitions with no runtime invocation occurrence.
            for (address, entry) in &self.call_sources.expression_entries {
                self.work.step()?;
                let ScalarSourceSite::Node {
                    fragment: fragment_id,
                    node: node_id,
                } = &address.site
                else {
                    return Err(ContractLoweringError::InvalidFunctionBinding {
                        detail: "node publication contains a standalone scalar source".into(),
                    });
                };
                let (fragment_id, node_id) = (*fragment_id, *node_id);
                let expression_id = address.definition;
                let fragment = finished_fragments.get(&fragment_id).ok_or(
                    ContractLoweringError::UnknownFragmentCompletion {
                        fragment: fragment_id,
                    },
                )?;
                let node = fragment.nodes().get(&node_id).ok_or(
                    ContractLoweringError::IdentitySpaceExhausted("expression node"),
                )?;
                let source = node
                    .expressions
                    .as_ref()
                    .and_then(|unit| unit.definition(expression_id))
                    .ok_or(ContractLoweringError::IdentitySpaceExhausted("expression"))?;
                validate_expression_source_entry_observed(
                    entry,
                    address.site.owner(),
                    source,
                    &mut self.work,
                )?;
            }
            for (&(fragment_id, node_id), entry) in &self.call_sources.table_entries {
                self.work.step()?;
                let fragment = finished_fragments.get(&fragment_id).ok_or(
                    ContractLoweringError::UnknownFragmentCompletion {
                        fragment: fragment_id,
                    },
                )?;
                let source = fragment
                    .nodes()
                    .get(&node_id)
                    .ok_or(ContractLoweringError::IdentitySpaceExhausted("node"))?;
                validate_table_source_entry_observed(
                    entry,
                    super::unit_source::UnitDefinitions::from_node(source),
                    source,
                    &mut self.work,
                )?;
            }
            let mut call_tables =
                self.author_relation_tables(&finished_fragments, &node_effects, &parameters)?;
            let mut authored_fragments = BTreeMap::new();
            for (id, fragment) in finished_fragments {
                let calls = call_tables.remove(&id).ok_or(
                    super::package_semantics::PackageSemanticsError::InvalidSource(
                        "fragment has no completed original relation call table",
                    ),
                )?;
                let fragment = fragment
                    .with_frozen_calls_observed(calls, self.control)
                    .map_err(super::package_semantics::PackageSemanticsError::from)?;
                authored_fragments.insert(id, fragment);
                self.work.step()?;
            }
            for filter in self.materialize_runtime_filters(&authored_fragments)? {
                self.plan_builder.add_runtime_filter(filter)?;
            }
            for edge in std::mem::take(&mut self.edges).into_values() {
                self.work.step()?;
                self.plan_builder.add_edge(edge)?;
            }
            for fragment in authored_fragments.into_values() {
                self.work.step()?;
                self.plan_builder.add_fragment(fragment)?;
            }
            Ok(Some(parameters))
        })();
        if let Err(ContractLoweringError::Control(cause)) = &result {
            return Err(ContractLoweringError::Control(cause.clone()));
        }
        // Success and ordinary refusals complete the original lowering scope.
        // An originating control refusal must never trigger another callback.
        self.work.finish()?;
        if let Some(parameters) = result? {
            self.plan_builder = self.plan_builder.with_semantic_parameters(parameters);
        }
        self.plan_builder = self
            .plan_builder
            .with_constant_pools(self.constant_emission.into_pools());
        Ok(LoweredSqlPhysicalDraft::from_lowering(
            self.plan_builder,
            self.call_sources,
            self.functions,
            result_declaration,
            self.display.is_none().then_some(self.detail),
        ))
    }

    fn materialize_runtime_filters(
        &mut self,
        fragments: &BTreeMap<FragmentId, Fragment>,
    ) -> Result<Vec<RuntimeFilter>, ContractLoweringError> {
        for id in self.runtime_filter_probes.keys() {
            if !self.runtime_filter_builds.contains_key(id) {
                return Err(ContractLoweringError::InvalidRuntimeFilter {
                    id: *id,
                    detail: "probe has no static producer".to_string(),
                });
            }
        }
        let mut parents = BTreeMap::new();
        if self
            .runtime_filter_builds
            .values()
            .any(|build| matches!(build, PendingRuntimeFilterBuild::AggregateTopN { .. }))
        {
            for (fragment, plan) in fragments {
                for node in plan.nodes().values() {
                    self.work.step()?;
                    if let (
                        NodeKind::TopN {
                            phase: ContractTopNPhase::Partial,
                            ..
                        },
                        [input],
                    ) = (&node.kind, node.inputs.as_ref())
                        && parents.insert((*fragment, *input), node.id).is_some()
                    {
                        return Err(ContractLoweringError::UnsupportedTopNShape {
                            detail: "ambiguous partial TopN parent",
                        });
                    }
                }
            }
        }
        let mut filters = self
            .runtime_filter_builds
            .iter()
            .map(|(legacy_id, build)| {
                let probes = self.runtime_filter_probes.get(legacy_id).ok_or_else(|| {
                    ContractLoweringError::InvalidRuntimeFilter {
                        id: *legacy_id,
                        detail: "producer has no static consumer witness".to_string(),
                    }
                })?;
                materialize_runtime_filter(
                    *legacy_id,
                    build,
                    probes,
                    fragments,
                    &parents,
                    &mut self.work,
                )
            })
            .collect::<Result<Vec<_>, _>>()?;
        if let Some(scope) = &self.required_repair {
            filters.push(scope.materialize()?);
        }
        // Resolve retained CTEs and optional filters with the required scope in the graph.
        for annotation in resolve_waits_observed(
            &mut filters,
            fragments,
            &mut self.edges,
            &self.cte_estimates,
            &mut self.work,
        )? {
            self.plan_builder.add_annotation(annotation);
        }
        Ok(filters)
    }

    fn record_edge(&mut self, edge: Edge) -> Result<(), ContractLoweringError> {
        let id = edge.id;
        match self.edges.entry(id) {
            std::collections::btree_map::Entry::Vacant(entry) => {
                entry.insert(edge);
                Ok(())
            }
            std::collections::btree_map::Entry::Occupied(_) => {
                Err(novarocks_physical_plan::BuildError::DuplicateEdge(id).into())
            }
        }
    }

    fn relational_delivery(&self) -> novarocks_physical_plan::DeliveryRequirement {
        use novarocks_physical_plan::{DeliveryRequirement, FragmentInputCompletion};
        match self.input_completion {
            FragmentInputCompletion::MayShortCircuit => DeliveryRequirement::DemandDriven,
            FragmentInputCompletion::MustDrain => DeliveryRequirement::MustDrain,
        }
    }

    fn begin_lower_node(&mut self, plan: &PhysicalPlanNode) -> Result<(), ContractLoweringError> {
        self.work.step()?;
        if self.input_completion == novarocks_physical_plan::FragmentInputCompletion::MustDrain
            && !self
                .required_repair
                .as_ref()
                .is_some_and(|scope| scope.owns_cte_input(&plan.kind))
        {
            check_maintenance_input(&plan.kind)?;
        }
        Ok(())
    }

    fn lower_node(
        &mut self,
        plan: &PhysicalPlanNode,
    ) -> Result<LoweredNode, ContractLoweringError> {
        self.lower_node_with_parent_projection(plan, false)
    }

    fn lower_node_with_parent_projection(
        &mut self,
        plan: &PhysicalPlanNode,
        parent_projects: bool,
    ) -> Result<LoweredNode, ContractLoweringError> {
        self.begin_lower_node(plan)?;
        let lowered = match &plan.kind {
            PhysicalPlanKind::Scan(scan) => self.lower_scan(plan, scan),
            PhysicalPlanKind::Values(values) => self.lower_values(plan, values),
            PhysicalPlanKind::SystemTable(table) => self.lower_system_table(plan, table),
            PhysicalPlanKind::Filter(filter) => self.lower_filter(plan, &filter.predicate),
            PhysicalPlanKind::Project(project) => self.lower_project(plan, &project.items),
            PhysicalPlanKind::PersistentGroupingHash(hash) => {
                self.lower_persistent_grouping_hash(plan, hash)
            }

            PhysicalPlanKind::Limit(limit) => self.lower_limit(plan, limit),
            PhysicalPlanKind::Sort(sort) => self.lower_sort(plan, sort),
            PhysicalPlanKind::TopN(topn) => self.lower_topn(plan, topn),
            PhysicalPlanKind::AssertOneRow(assertion) => self.lower_assertion(plan, assertion),
            PhysicalPlanKind::GenerateSeries(series) => self.lower_generate_series(plan, series),
            PhysicalPlanKind::Repeat(repeat) => self.lower_repeat(plan, repeat),
            PhysicalPlanKind::Window(window) => self.lower_window(plan, window, parent_projects),
            PhysicalPlanKind::RowPattern(pattern) => {
                self.lower_row_pattern(plan, pattern, parent_projects)
            }
            PhysicalPlanKind::TableFunction(function) => self.lower_table_function(plan, function),
            PhysicalPlanKind::Redistribute(redistribute) => {
                self.lower_redistribute(plan, redistribute, None)
            }
            PhysicalPlanKind::HashJoin(join) => self.lower_hash_join(plan, join),
            PhysicalPlanKind::NestLoopJoin(join) => self.lower_nest_loop_join(plan, join),
            PhysicalPlanKind::SetOp(set_op) => self.lower_set_op(plan, set_op),
            PhysicalPlanKind::HashAggregate(aggregate) => {
                self.lower_hash_aggregate(plan, aggregate)
            }
            PhysicalPlanKind::CTEAnchor(anchor) => self.lower_cte_anchor(plan, anchor),
            PhysicalPlanKind::CTEProduce(_) => Err(ContractLoweringError::InvalidCte {
                detail: "CTEProduce is only valid as the first child of its CTEAnchor".into(),
            }),
            PhysicalPlanKind::CTEConsume(consume) => {
                self.lower_cte_consume(plan, consume, ExchangeLayout::RoundRobin)
            }
            PhysicalPlanKind::ChangeEventExpand(expand) => {
                self.lower_change_event_expand(plan, expand)
            }
            PhysicalPlanKind::ContentApply {
                verify_only,
                route_keys,
                demand_keys,
            } => self.lower_content_apply(plan, *verify_only, route_keys, demand_keys),
        }?;
        self.finish_lower_node(plan, &lowered)?;
        Ok(lowered)
    }

    fn finish_lower_node(
        &mut self,
        plan: &PhysicalPlanNode,
        lowered: &LoweredNode,
    ) -> Result<(), ContractLoweringError> {
        self.record_runtime_filter_probes(plan, lowered)?;
        self.annotate_node(plan, lowered)
    }

    fn record_runtime_filter_probes(
        &mut self,
        plan: &PhysicalPlanNode,
        lowered: &LoweredNode,
    ) -> Result<(), ContractLoweringError> {
        for intent in &plan.probe_runtime_filters {
            if self.unstatable_runtime_filters.contains(&intent.filter_id) {
                continue;
            }
            let column = identity_column_ref(&intent.probe_expr).ok_or_else(|| {
                ContractLoweringError::InvalidRuntimeFilter {
                    id: intent.filter_id,
                    detail: format!(
                        "probe expression is {}, not one exact physical value",
                        expression_kind_name(&intent.probe_expr.kind)
                    ),
                }
            })?;
            // A probe retained at its producing join applies to the input
            // key, even when the join publishes no columns.
            let value = match self.runtime_filter_builds.get(&intent.filter_id) {
                Some(PendingRuntimeFilterBuild::Join {
                    fragment,
                    node,
                    probe_column,
                    probe_value,
                    ..
                }) if (*fragment, *node) == (lowered.fragment, lowered.node) => {
                    (*probe_column == column).then_some(*probe_value)
                }
                _ => lowered.columns.get(&column).copied(),
            }
            .ok_or_else(|| ContractLoweringError::InvalidRuntimeFilter {
                id: intent.filter_id,
                detail: format!("probe ColumnId {} has no lowered ValueId", column.0),
            })?;
            self.runtime_filter_probes
                .entry(intent.filter_id)
                .or_default()
                .push(PendingRuntimeFilterProbe {
                    fragment: lowered.fragment,
                    node: lowered.node,
                    value,
                    scan_source: matches!(plan.kind, PhysicalPlanKind::Scan(_)),
                });
        }
        Ok(())
    }

    fn annotate_node(
        &mut self,
        plan: &PhysicalPlanNode,
        lowered: &LoweredNode,
    ) -> Result<(), ContractLoweringError> {
        if !self
            .annotated_nodes
            .insert((lowered.fragment, lowered.node))
        {
            return Ok(());
        }
        let subject =
            novarocks_physical_plan::AnnotationSubject::Node(lowered.fragment, lowered.node);
        // A CTE read is charged for reading its producer. The node lowered from
        // it receives an exchange, which only a redistribution above estimates.
        let cost = match &plan.kind {
            PhysicalPlanKind::CTEConsume(_) => None,
            _ => plan.stats.cost_estimate.as_ref(),
        };
        let key = crate::compiler::SqlExplainNodeKey::new(lowered.fragment, lowered.node);
        let estimated = !matches!(plan.kind, PhysicalPlanKind::CTEConsume(_));
        let scan = matches!(plan.kind, PhysicalPlanKind::Scan(_));
        if let Some(display) = self.display.as_deref_mut() {
            display
                .record(key, plan, &lowered.output, self.control)
                .map_err(|e| ContractLoweringError::Display(Box::new(e)))?;
            if estimated {
                display
                    .estimate(key, &plan.stats, cost, scan)
                    .map_err(|e| ContractLoweringError::Display(Box::new(e)))?;
            }
        } else {
            let control = crate::compiler::SqlCompileControl::unbounded();
            let _ = self.detail.record(key, plan, &lowered.output, &control);
            if estimated {
                let _ = self.detail.estimate(key, &plan.stats, cost, scan);
            }
        }
        if let Some(estimates) = estimates::node_estimates(&plan.stats, cost) {
            self.plan_builder.add_annotation(PlanAnnotation {
                subject,
                key: estimates::ESTIMATES_KEY.into(),
                value: estimates.into_boxed_str(),
            });
        }
        if let Some(cost) = &plan.stats.reorder_cost
            && let Some(estimates) = estimates::node_estimates(&plan.stats, Some(cost))
        {
            self.plan_builder.add_annotation(PlanAnnotation {
                subject,
                key: estimates::REORDER_COST_KEY.into(),
                value: estimates.into_boxed_str(),
            });
        }
        if let PhysicalPlanKind::SystemTable(table) = &plan.kind {
            self.plan_builder.add_annotation(PlanAnnotation {
                subject,
                key: "sql.relation".into(),
                value: table.relation.declaration.qualified_name().into_boxed_str(),
            });
            for (key, value) in [
                (
                    "sql.system.required_columns",
                    format!("{:?}", table.relation.required_columns),
                ),
                (
                    "sql.system.key_constraint",
                    format!("{:?}", table.key_constraint.columns()),
                ),
            ] {
                self.plan_builder.add_annotation(PlanAnnotation {
                    subject,
                    key: key.into(),
                    value: value.into_boxed_str(),
                });
            }
        }
        if let PhysicalPlanKind::Scan(scan) = &plan.kind {
            let relation = match &scan.alias {
                Some(alias) => format!("{}.{} (alias={alias})", scan.database, scan.table.name),
                None => format!("{}.{}", scan.database, scan.table.name),
            };
            self.plan_builder.add_annotation(PlanAnnotation {
                subject,
                key: "sql.relation".into(),
                value: relation.into_boxed_str(),
            });
            let crate::planner::table::ScanSource::Sql(source) = &scan.table.source;
            if !source.system_samples().is_empty() {
                let samples = source.system_samples().iter();
                let samples: Vec<_> = samples.map(|ratio| (ratio * 100.).to_string()).collect();
                self.plan_builder.add_annotation(PlanAnnotation {
                    subject,
                    key: "sql.split_samples".into(),
                    value: format!("SYSTEM ({}) percent", samples.join(", ")).into_boxed_str(),
                });
            }
            if let Some(materialized_view) = &scan.mv_rewritten_from {
                // Two facts, two annotations. `rewritten with mv:` promises
                // the view the scan reads, and a reader who wants to know
                // which view answered their query has nowhere else to look
                // for it; the publication provenance is what pins that answer
                // to an exact published state, and it belongs on its own line
                // rather than standing where the name was promised.
                self.plan_builder.add_annotation(PlanAnnotation {
                    subject,
                    key: "sql.mv_rewritten_from".into(),
                    value: materialized_view.name().into(),
                });
                self.plan_builder.add_annotation(PlanAnnotation {
                    subject,
                    key: "sql.mv_rewrite_provenance".into(),
                    value: mv_rewrite_provenance_annotation(materialized_view)?,
                });
            }
        }
        self.annotate_output_display_names(lowered);
        Ok(())
    }

    /// Publish a value's frozen display name where that value is introduced.
    /// An ExchangeImport is a new identity even when its SQL column is unchanged.
    fn annotate_output_display_names(&mut self, lowered: &LoweredNode) {
        for (value, display_name) in lowered.output.iter().zip(&lowered.display_names) {
            if let std::collections::btree_map::Entry::Vacant(entry) =
                self.annotated_values.entry((lowered.fragment, *value))
            {
                entry.insert(display_name.clone());
                self.plan_builder.add_annotation(PlanAnnotation {
                    subject: novarocks_physical_plan::AnnotationSubject::Value(
                        lowered.fragment,
                        *value,
                    ),
                    key: "sql.display_name".into(),
                    value: display_name.as_str().into(),
                });
            }
        }
    }

    fn allocate_fragment(&mut self) -> Result<FragmentId, ContractLoweringError> {
        let id = FragmentId::new(self.next_fragment);
        self.next_fragment = self
            .next_fragment
            .checked_add(1)
            .ok_or(ContractLoweringError::IdentitySpaceExhausted("fragment"))?;
        self.fragments.insert(id, FragmentBuilder::new(id));
        Ok(id)
    }

    fn lower_content_apply(
        &mut self,
        plan: &PhysicalPlanNode,
        verify_only: bool,
        route_keys: &[u32],
        demand_keys: &[u32],
    ) -> Result<LoweredNode, ContractLoweringError> {
        use novarocks_physical_plan::{
            ContentApplySpec, ContentApplyTarget, SummaryAuthor, SummaryKind, SummaryOutput,
        };

        expect_children(plan, 2)?;
        let [weighted, target] = plan.children.as_slice() else {
            unreachable!("validated ContentApply arity");
        };
        let width = plan
            .output_columns
            .len()
            .checked_sub(5)
            .filter(|width| *width != 0)
            .ok_or_else(|| invalid_write("content application requires visible columns".into()))?;
        if weighted.output_columns.len() != width + 1 || target.output_columns.len() != width + 4 {
            return Err(invalid_write(
                "content application has unexpected input widths".into(),
            ));
        }
        if self.input_completion != novarocks_physical_plan::FragmentInputCompletion::MustDrain {
            return Err(invalid_write(
                "content application requires full input coverage".into(),
            ));
        }
        if self.delete_verification.is_some() {
            return Err(invalid_write(
                "a refresh has more than one deletion verification author".into(),
            ));
        }

        let scheme = self.allocate_hash_scheme()?;
        let weighted_source = self.lower_exchange_source(weighted, "ContentApply")?;
        let target_source = self.lower_exchange_source(target, "ContentApply")?;
        require_lowered_output_shape("ContentApply", &weighted_source, &weighted.output_columns)?;
        require_lowered_output_shape("ContentApply", &target_source, &target.output_columns)?;
        let (target_fragment, target_scan, source_values) = (
            target_source.fragment,
            target_source.node,
            target_source.output.clone(),
        );
        let mut weighted_columns = weighted.output_columns.clone();
        let mut target_columns = target.output_columns.clone();
        // A signed producer can retain physical nullability below a guarded
        // old/new projection. Use one comparison declaration for both imports
        // and the emitted rows. The original scan and edge sender stay exact.
        for ordinal in 0..width {
            self.work.step()?;
            let planned = &plan.output_columns[ordinal].value_type;
            let left = self.value_declared_type_in(
                weighted_source.fragment,
                weighted_source.output[ordinal],
            )?;
            let right =
                self.value_declared_type_in(target_source.fragment, target_source.output[ordinal])?;
            let Some(common) = content_apply_value_type(planned, &left, &right, &mut self.work)?
            else {
                return Err(invalid_write(format!(
                    "content application field {ordinal} differs from its frozen value and layout: weighted {left:?}, target {right:?}, planned {planned:?}"
                )));
            };
            weighted_columns[ordinal].value_type = common.clone();
            target_columns[ordinal].value_type = common;
        }
        let mut lower_input = |source: LoweredNode, columns: &[OutputColumn]| {
            let keys = route_keys
                .iter()
                .map(|&ordinal| {
                    columns
                        .get(ordinal as usize)
                        .filter(|_| (ordinal as usize) < width)
                        .map(|column| column.column_id)
                        .ok_or_else(|| {
                            invalid_write(
                                "content routing ordinal exceeds the visible layout".into(),
                            )
                        })
                })
                .collect::<Result<Box<[_]>, _>>()?;
            self.append_exchange(
                source,
                columns,
                ExchangeLayout::Hash {
                    keys,
                    scheme: scheme.clone(),
                },
            )
        };
        let weighted = lower_input(weighted_source, &weighted_columns)?;
        let target = lower_input(target_source, &target_columns)?;
        let node = self.fragment_mut().reserve_node_id()?;
        for &content_ordinal in demand_keys {
            self.work.step()?;
            let ordinal = content_ordinal as usize;
            if ordinal >= width {
                return Err(invalid_write(
                    "content demand ordinal exceeds the visible layout".into(),
                ));
            }
            let filter_id = self
                .runtime_filter_builds
                .last_key_value()
                .map_or(Some(0), |(id, _)| id.checked_add(1))
                .ok_or(ContractLoweringError::IdentitySpaceExhausted(
                    "content demand channel",
                ))?;
            self.runtime_filter_builds.insert(
                filter_id,
                PendingRuntimeFilterBuild::ContentDemand {
                    fragment: self.current_fragment,
                    node,
                    content_ordinal,
                    weighted: weighted.output[ordinal],
                },
            );
            self.runtime_filter_probes.insert(
                filter_id,
                vec![PendingRuntimeFilterProbe {
                    fragment: target_fragment,
                    node: target_scan,
                    value: source_values[ordinal],
                    scan_source: true,
                }],
            );
        }
        let mut data = Vec::with_capacity(plan.output_columns.len());
        let mut columns = BTreeMap::new();
        for (ordinal, column) in plan.output_columns.iter().enumerate() {
            self.work.step()?;
            let ty = if ordinal < width {
                value_type(&weighted_columns[ordinal])
            } else {
                value_type(column)
            };
            let value = self.fragment_mut().add_value(
                ty,
                ValueOrigin::NodeOutput {
                    node,
                    output_ordinal: checked_ordinal("ContentApply output", ordinal)?,
                },
            )?;
            if columns.insert(column.column_id, value).is_some() {
                return Err(ContractLoweringError::DuplicateColumnDefinition {
                    node: "ContentApply",
                    column: column.column_id,
                });
            }
            data.push(value);
        }
        let [requested, matched, insufficient, fingerprint] =
            SummaryKind::DeleteVerification.fields()
        else {
            unreachable!("fixed deletion verification fields");
        };
        let mut summary_value = |field| {
            self.fragment_mut()
                .add_value(summary_value_type(field), ValueOrigin::Summary { field })
        };
        let summary_columns = novarocks_physical_plan::SummaryColumns::delete_verification(
            summary_value(*requested)?,
            summary_value(*matched)?,
            summary_value(*insufficient)?,
            summary_value(*fingerprint)?,
        );
        let summary = SummaryOutput {
            edge: self.plan_builder.reserve_edge_id()?,
            columns: summary_columns,
            author: SummaryAuthor::Node(node),
        };
        let mut physical_output = data.clone();
        physical_output.extend_from_slice(summary_columns.values());
        self.fragment_mut().add_row_consuming(
            node,
            Box::new([weighted.node, target.node]),
            RequiredInputs::AsProduced,
            Distribution::Unconstrained,
            physical_output.into_boxed_slice(),
            NodeKind::ContentApply(ContentApplySpec {
                verify_only,
                weighted_content: weighted.output[..width].into(),
                target_content: target.output[..width].into(),
                route_keys: route_keys.into(),
                weight: weighted.output[width],
                target: ContentApplyTarget {
                    file: target.output[width],
                    position: target.output[width + 1],
                    spec_id: target.output[width + 2],
                    partition: target.output[width + 3],
                },
            }),
        )?;
        self.delete_verification = Some((self.current_fragment, summary));
        Ok(LoweredNode {
            fragment: self.current_fragment,
            node,
            output: data.into_boxed_slice(),
            columns,
            properties: PhysicalProperties {
                local: novarocks_physical_plan::LocalLayout::Unknown,
                distribution: Distribution::Unconstrained,
                row_multiplicity: RowMultiplicity::SingleCopy,
                ordering: Box::default(),
            },
            display_names: plan
                .output_columns
                .iter()
                .map(|column| column.name.clone())
                .collect(),
        })
    }

    fn lower_change_event_expand(
        &mut self,
        plan: &PhysicalPlanNode,
        expand: &crate::planner::physical::DistributedChangeEventExpandNode,
    ) -> Result<LoweredNode, ContractLoweringError> {
        expect_children(plan, 1)?;
        require_output_shape(
            "ChangeEventExpand",
            &plan.output_columns,
            &expand.output_columns,
        )?;
        let child = self.lower_node(&plan.children[0])?;
        require_single_copy_input("ChangeEventExpand", &child.properties)?;
        let node = self.fragment_mut().reserve_node_id()?;
        let mut output = Vec::with_capacity(plan.output_columns.len());
        let mut columns = BTreeMap::new();
        for (ordinal, column) in plan.output_columns.iter().enumerate() {
            let value = self.fragment_mut().add_value(
                value_type(column),
                ValueOrigin::NodeOutput {
                    node,
                    output_ordinal: checked_ordinal("ChangeEventExpand output", ordinal)?,
                },
            )?;
            if columns.insert(column.column_id, value).is_some() {
                return Err(ContractLoweringError::DuplicateColumnDefinition {
                    node: "ChangeEventExpand",
                    column: column.column_id,
                });
            }
            output.push(value);
        }
        let effect_ordinal = plan
            .output_columns
            .iter()
            .position(|column| column.column_id == expand.effect_column_id)
            .ok_or_else(|| invalid_write("change-event effect column is absent".into()))?;
        let effect_output = output[effect_ordinal];
        let events = expand
            .events
            .iter()
            .map(|event| {
                let predicate = event
                    .predicate
                    .as_ref()
                    .map(|predicate| {
                        let definition = self.lower_expression(node, predicate, &child.columns)?;
                        self.root_definition(
                            node,
                            definition,
                            EvaluationDemand::TruthOnly,
                            RootScope::Port(0),
                        )
                    })
                    .transpose()?;
                let mut assigned = BTreeSet::new();
                let assignments = event
                    .assignments
                    .iter()
                    .map(|assignment| {
                        if assignment.output_column_id == expand.effect_column_id
                            || !assigned.insert(assignment.output_column_id)
                        {
                            return Err(invalid_write(
                                "change-event assignment repeats or targets the effect output"
                                    .into(),
                            ));
                        }
                        let value = columns
                            .get(&assignment.output_column_id)
                            .copied()
                            .ok_or_else(|| {
                                invalid_write(
                                    "change-event assignment targets an unknown output".into(),
                                )
                            })?;
                        let expression = assignment
                            .expr
                            .as_ref()
                            .map(|expression| {
                                let definition =
                                    self.lower_expression(node, expression, &child.columns)?;
                                self.root_definition(
                                    node,
                                    definition,
                                    EvaluationDemand::Value,
                                    RootScope::Port(0),
                                )
                            })
                            .transpose()?;
                        Ok(novarocks_physical_plan::ChangeAssignment {
                            output: value,
                            expression,
                            write_input: assignment.write_input.clone(),
                        })
                    })
                    .collect::<Result<Vec<_>, ContractLoweringError>>()?;
                Ok(ChangeEventSpec {
                    predicate,
                    effect: event.effect,
                    assignments: assignments.into_boxed_slice(),
                })
            })
            .collect::<Result<Vec<_>, ContractLoweringError>>()?;
        self.fragment_mut().add_row_rewriting(
            node,
            child.node,
            None,
            output.clone().into_boxed_slice(),
            NodeKind::ChangeEventExpand {
                events: events.into_boxed_slice(),
                effect_output,
            },
        )?;
        let properties = self
            .fragment_mut()
            .node_output_properties(node)
            .expect("the node was just inserted")
            .clone();
        Ok(LoweredNode {
            fragment: self.current_fragment,
            node,
            output: output.into_boxed_slice(),
            columns,
            properties,
            display_names: plan
                .output_columns
                .iter()
                .map(|column| column.name.clone())
                .collect::<Vec<_>>()
                .into_boxed_slice(),
        })
    }

    fn lower_cte_anchor(
        &mut self,
        plan: &PhysicalPlanNode,
        anchor: &crate::planner::payload::PlanCTEAnchorNode,
    ) -> Result<LoweredNode, ContractLoweringError> {
        expect_children(plan, 2)?;
        let produce_plan = &plan.children[0];
        let PhysicalPlanKind::CTEProduce(produce) = &produce_plan.kind else {
            return Err(ContractLoweringError::InvalidCte {
                detail: "CTEAnchor first child is not CTEProduce".into(),
            });
        };
        if anchor.cte_id != produce.cte_id {
            return Err(ContractLoweringError::InvalidCte {
                detail: format!(
                    "CTEAnchor id {} differs from producer id {}",
                    anchor.cte_id, produce.cte_id
                ),
            });
        }
        if self.cte_producers.contains_key(&anchor.cte_id) {
            return Err(ContractLoweringError::InvalidCte {
                detail: format!("duplicate active CTE definition {}", anchor.cte_id),
            });
        }
        expect_children(produce_plan, 1)?;
        require_output_shape(
            "CTEProduce",
            &produce_plan.output_columns,
            &produce.output_columns,
        )?;
        require_output_shape(
            "CTEProduce child",
            &produce.output_columns,
            &produce_plan.children[0].output_columns,
        )?;

        let destination = self.current_fragment;
        let producer_fragment = self.allocate_fragment()?;
        self.current_fragment = producer_fragment;
        let producer_root = self.lower_node(&produce_plan.children[0])?;
        if producer_root.fragment != producer_fragment
            && !self.completions.contains_key(&producer_fragment)
        {
            return Err(ContractLoweringError::UnexpectedFragment {
                node: "CTEProduce",
                expected: producer_fragment,
                actual: producer_root.fragment,
            });
        }
        // A nested request may have closed its original sender.
        let producer_fragment = producer_root.fragment;
        require_single_copy_input("CTEProduce", &producer_root.properties)?;
        if producer_root.output.len() != produce.output_columns.len() {
            return Err(ContractLoweringError::ArityMismatch {
                context: "CTEProduce output",
                expected: produce.output_columns.len(),
                actual: producer_root.output.len(),
            });
        }
        self.cte_estimates.insert(
            producer_fragment,
            super::wait_graph::ProducerEstimate::from_plan(
                &produce_plan.children[0],
                &mut self.work,
            )
            .map_err(wait_graph_error)?,
        );
        let mut outputs = BTreeMap::new();
        for (column, value) in produce.output_columns.iter().zip(&producer_root.output) {
            if outputs
                .insert(column.column_id, (*value, value_type(column)))
                .is_some()
            {
                return Err(ContractLoweringError::InvalidCte {
                    detail: format!(
                        "CTE producer {} repeats output column {}",
                        anchor.cte_id, column.column_id
                    ),
                });
            }
        }
        self.cte_producers.insert(
            anchor.cte_id,
            CteProducer {
                fragment: producer_fragment,
                root: producer_root.node,
                outputs,
                edges: Vec::new(),
            },
        );

        self.current_fragment = destination;
        let mut body = self.lower_node(&plan.children[1])?;
        require_output_shape(
            "CTEAnchor",
            &plan.output_columns,
            &plan.children[1].output_columns,
        )?;
        let producer = self
            .cte_producers
            .remove(&anchor.cte_id)
            .expect("the active CTE producer was inserted before lowering its body");
        if producer.edges.is_empty() {
            return Err(ContractLoweringError::InvalidCte {
                detail: format!("CTE producer {} has no consumers", anchor.cte_id),
            });
        }
        self.complete_fragment(
            producer.fragment,
            producer.root,
            FragmentSink::Multicast {
                edges: producer.edges.into_boxed_slice(),
            },
        )?;
        body.display_names = plan
            .output_columns
            .iter()
            .map(|column| column.name.clone())
            .collect::<Vec<_>>()
            .into_boxed_slice();
        Ok(body)
    }

    fn lower_cte_consume(
        &mut self,
        plan: &PhysicalPlanNode,
        consume: &crate::planner::payload::PlanCTEConsumeNode,
        layout: ExchangeLayout,
    ) -> Result<LoweredNode, ContractLoweringError> {
        expect_children(plan, 0)?;
        require_output_shape("CTEConsume", &plan.output_columns, &consume.output_columns)?;
        if consume.output_columns.len() != consume.producer_column_ids.len() {
            return Err(ContractLoweringError::ArityMismatch {
                context: "CTEConsume producer mapping",
                expected: consume.output_columns.len(),
                actual: consume.producer_column_ids.len(),
            });
        }
        let mut output_ids = BTreeSet::new();
        for column in &consume.output_columns {
            if !output_ids.insert(column.column_id) {
                return Err(ContractLoweringError::InvalidCte {
                    detail: format!(
                        "CTE consumer {} repeats output column {}",
                        consume.cte_id, column.column_id
                    ),
                });
            }
        }
        let producer = self.cte_producers.get(&consume.cte_id).ok_or_else(|| {
            ContractLoweringError::InvalidCte {
                detail: format!(
                    "CTE consumer references unknown or out-of-scope producer {}",
                    consume.cte_id
                ),
            }
        })?;
        let producer_fragment = producer.fragment;
        let selected_outputs = consume
            .output_columns
            .iter()
            .zip(&consume.producer_column_ids)
            .enumerate()
            .map(|(ordinal, (consumer_column, producer_column_id))| {
                let (producer_value, producer_type) = producer
                    .outputs
                    .get(producer_column_id)
                    .ok_or_else(|| ContractLoweringError::InvalidCte {
                        detail: format!(
                            "CTE consumer {} references missing producer column {} at ordinal {}",
                            consume.cte_id, producer_column_id, ordinal
                        ),
                    })?;
                let consumer_type = value_type(consumer_column);
                if &consumer_type != producer_type {
                    return Err(ContractLoweringError::OutputColumnMismatch {
                        node: "CTEConsume",
                        ordinal,
                        detail: format!(
                            "producer column {} has type {:?}, consumer output {} has type {:?}",
                            producer_column_id,
                            producer_type,
                            consumer_column.column_id,
                            consumer_type
                        ),
                    });
                }
                Ok((*producer_value, consumer_type))
            })
            .collect::<Result<Vec<_>, _>>()?;

        let destination = self.current_fragment;
        if destination == producer_fragment {
            return Err(ContractLoweringError::InvalidCte {
                detail: format!(
                    "CTE consumer {} cannot receive in its producer fragment",
                    consume.cte_id
                ),
            });
        }
        let edge = self.plan_builder.reserve_edge_id()?;
        let receiver = self.fragment_mut().reserve_node_id()?;
        let mut projection = Vec::with_capacity(consume.output_columns.len());
        let mut receive_mapping = Vec::with_capacity(consume.output_columns.len());
        let mut output = Vec::with_capacity(consume.output_columns.len());
        let mut source_columns = BTreeMap::new();
        let mut columns = BTreeMap::new();
        for (consumer_column, (producer_value, consumer_type)) in
            consume.output_columns.iter().zip(selected_outputs)
        {
            let imported = self.fragment_mut().add_value(
                consumer_type,
                ValueOrigin::CteImport {
                    edge,
                    producer_fragment,
                    producer_value,
                },
            )?;
            projection.push(producer_value);
            receive_mapping.push((producer_value, imported));
            output.push(imported);
            source_columns.insert(consumer_column.column_id, producer_value);
            columns.insert(consumer_column.column_id, imported);
        }
        let partitioning = exchange_partitioning(layout, &source_columns, &columns)?;
        self.fragment_mut().add_exchange_source(
            receiver,
            edge,
            receive_mapping.clone().into_boxed_slice(),
            output.clone().into_boxed_slice(),
            partitioning.destination.clone(),
            partitioning.destination_multiplicity,
        )?;
        let properties = self
            .fragment_mut()
            .node_output_properties(receiver)
            .expect("the exchange source was just inserted")
            .clone();
        let edge_contract = Edge {
            merge_keys: None,
            role: novarocks_physical_plan::OutputRole::Relational,
            delivery: novarocks_physical_plan::DeliveryRequirement::DemandDriven,
            id: edge,
            kind: EdgeKind::CteMulticast(novarocks_physical_plan::CteDeliveryMode::Coupled),
            source: EdgeSource {
                port: novarocks_physical_plan::FragmentOutputPort::Root,
                fragment: producer_fragment,
                projection: projection.into_boxed_slice(),
            },
            destination: EdgeDestination {
                fragment: destination,
                node: receiver,
                receive_mapping: receive_mapping.into_boxed_slice(),
            },
            partitioning,
        };
        self.record_edge(edge_contract)?;

        self.cte_producers
            .get_mut(&consume.cte_id)
            .expect("the CTE producer stays active through body lowering")
            .edges
            .push(edge);
        Ok(LoweredNode {
            fragment: destination,
            node: receiver,
            output: output.into_boxed_slice(),
            columns,
            properties,
            display_names: consume
                .output_columns
                .iter()
                .map(|column| column.name.clone())
                .collect::<Vec<_>>()
                .into_boxed_slice(),
        })
    }

    /// The hash partition space a fragment receives in.
    ///
    /// A space is one placement rule -- one hash function over one destination
    /// count -- and the keys fed to it are stated beside it, not in it. Every
    /// exchange into one fragment divides the same hash by the same count, so
    /// they are one space, and two inputs that arrived through different
    /// exchanges are co-partitioned exactly when they were hashed on the keys
    /// being compared. Minting a space per exchange instead would have made
    /// that depend on the order the lowering happened to visit them in.
    fn allocate_hash_scheme(&mut self) -> Result<HashPartitionScheme, ContractLoweringError> {
        self.allocate_exchange_hash_scheme(PartitionHashAlgorithm::ExchangeV1)
    }

    fn allocate_exchange_hash_scheme(
        &mut self,
        algorithm: PartitionHashAlgorithm,
    ) -> Result<HashPartitionScheme, ContractLoweringError> {
        let destination = self.current_fragment;
        if let Some(scheme) = self.exchange_hash_schemes.get(&destination) {
            if scheme.definition.algorithm != algorithm {
                return Err(ContractLoweringError::InvalidPlanIdentity {
                    detail: "redistributions into one fragment request different hash algorithms"
                        .into(),
                });
            }
            return Ok(scheme.clone());
        }
        let partition_class = match algorithm {
            PartitionHashAlgorithm::ExchangeV1 => b"sql-exchange".as_slice(),
            PartitionHashAlgorithm::ExchangeV2 => b"sql-exchange-v2".as_slice(),
            algorithm if algorithm.is_variant() => algorithm.stable_name().as_bytes(),
            _ => {
                return Err(ContractLoweringError::InvalidPlanIdentity {
                    detail: "ordinary hash space requires an ordinary exchange algorithm".into(),
                });
            }
        };
        let destination_bytes = destination.get().to_be_bytes();
        let space_bytes = partition_identity_digest(
            b"novarocks.uea5.partition-space.v1",
            self.plan_version,
            &[partition_class, &destination_bytes],
        );
        let count_bytes = partition_identity_digest(
            b"novarocks.uea5.partition-count.v1",
            self.plan_version,
            &[partition_class, &destination_bytes],
        );
        let scheme = HashPartitionScheme {
            space: PartitionSpaceId::try_new(space_bytes).map_err(|error| {
                ContractLoweringError::InvalidPlanIdentity {
                    detail: error.to_string(),
                }
            })?,
            count: PartitionCountParameter {
                id: PartitionCountParameterId::try_new(count_bytes).map_err(|error| {
                    ContractLoweringError::InvalidPlanIdentity {
                        detail: error.to_string(),
                    }
                })?,
                admissible: PartitionCountDomain {
                    min: self.dop_domain.min,
                    max: self.dop_domain.max,
                    requires_power_of_two: self.dop_domain.requires_power_of_two,
                },
            },
            definition: HashDefinition { algorithm },
        };
        self.exchange_hash_schemes
            .insert(destination, scheme.clone());
        Ok(scheme)
    }

    fn lower_scan(
        &mut self,
        plan: &PhysicalPlanNode,
        scan: &crate::planner::physical::PhysicalScanNode,
    ) -> Result<LoweredNode, ContractLoweringError> {
        expect_children(plan, 0)?;
        let crate::planner::table::ScanSource::Sql(source) = &scan.table.source;
        let scan_occurrence =
            scan.connector_read_occurrence()
                .ok_or(ContractLoweringError::MissingPlannerFact {
                    node: "Scan",
                    fact: "connector read occurrence",
                })?;
        let FinalizedConnectorRead { binding, contract } = self
            .connector_reads
            .as_mut()
            .ok_or(ContractLoweringError::MissingPlannerFact {
                node: "Scan",
                fact: "finalized connector read side table",
            })?
            .take(source.binding, scan_occurrence)
            .map_err(|error| ContractLoweringError::ConnectorRead {
                detail: error.to_string(),
            })?;
        if binding != source.binding || contract.sql_binding != source.binding {
            return Err(ContractLoweringError::ConnectorRead {
                detail: format!(
                    "scan occurrence {} connector contract carries a different SQL binding",
                    scan_occurrence.get()
                ),
            });
        }
        if contract.schema.len() != plan.output_columns.len() {
            return Err(ContractLoweringError::ArityMismatch {
                context: "Scan connector projection",
                expected: plan.output_columns.len(),
                actual: contract.schema.len(),
            });
        }

        let node = self.fragment_mut().reserve_node_id()?;
        if let Some(scope) = &mut self.required_repair {
            scope.visit_scan(plan, scan_occurrence, (self.current_fragment, node))?;
        }
        let mut output = Vec::with_capacity(plan.output_columns.len());
        let mut columns = BTreeMap::new();
        let mut connector_outputs = Vec::with_capacity(contract.schema.len());
        let mut relation_schema = Vec::with_capacity(contract.schema.len());
        let mut connector_values_by_request_ordinal = BTreeMap::new();
        for (ordinal, (column, field)) in plan
            .output_columns
            .iter()
            .zip(contract.schema.iter())
            .enumerate()
        {
            let request_ordinal =
                u32::try_from(ordinal).map_err(|_| ContractLoweringError::OrdinalOverflow {
                    context: "Scan connector projection",
                    ordinal,
                })?;
            if field.request_ordinal() != request_ordinal {
                return Err(ContractLoweringError::ConnectorRead {
                    detail: format!(
                        "scan connector field {} carries request ordinal {}",
                        ordinal,
                        field.request_ordinal()
                    ),
                });
            }
            // The connector names its own nested fields; the plan states the
            // type without that decoration, and this is where the two meet.
            let engine_type = full_source_type(field.engine_type());
            if engine_type != value_type(column) {
                return Err(ContractLoweringError::OutputColumnMismatch {
                    node: "Scan",
                    ordinal,
                    detail: format!(
                        "connector field {:?} differs from the published {:?}",
                        engine_type,
                        value_type(column)
                    ),
                });
            }
            let connector_column = field.column().clone();
            let execution_type = full_source_type(field.execution_type());
            if execution_type != engine_type {
                return Err(ContractLoweringError::OutputColumnMismatch {
                    node: "Scan",
                    ordinal,
                    detail: format!(
                        "connector execution type {:?} differs from its declared {:?}",
                        execution_type, engine_type
                    ),
                });
            }
            let value = self.fragment_mut().add_value(
                execution_type.clone(),
                ValueOrigin::ConnectorField {
                    scan_node: node,
                    field: connector_column.clone(),
                },
            )?;
            if connector_values_by_request_ordinal
                .insert(field.request_ordinal(), value)
                .is_some()
            {
                return Err(ContractLoweringError::ConnectorRead {
                    detail: format!(
                        "scan connector contract repeats request ordinal {}",
                        field.request_ordinal()
                    ),
                });
            }
            insert_output_column("Scan", ordinal, column, value, &mut columns)?;
            output.push(value);
            connector_outputs.push((connector_column.clone(), value));
            relation_schema.push(RelationField {
                column: connector_column,
                ty: execution_type,
            });
        }

        let mut decisions = BTreeMap::new();
        for predicate in &contract.predicates {
            let occurrence = predicate.occurrence().get();
            if decisions
                .insert(occurrence, predicate.guarantee())
                .is_some()
            {
                return Err(ContractLoweringError::ConnectorRead {
                    detail: format!(
                        "scan connector contract repeats predicate occurrence {occurrence}"
                    ),
                });
            }
        }
        let mut residuals = Vec::new();
        for (ordinal, predicate) in scan.predicates.iter().enumerate() {
            if *predicate.value_type.data_type() != DataType::Boolean {
                return Err(ContractLoweringError::PredicateIsNotBoolean {
                    actual: predicate.value_type.data_type().clone(),
                });
            }
            let occurrence =
                u32::try_from(ordinal).map_err(|_| ContractLoweringError::OrdinalOverflow {
                    context: "Scan predicate occurrence",
                    ordinal,
                })?;
            if decisions.remove(&occurrence) == Some(crate::compiler::ScanFilterDecision::Exact) {
                continue;
            }
            let definition = self.lower_expression(node, predicate, &columns)?;
            residuals.push(self.root_definition(
                node,
                definition,
                EvaluationDemand::TruthOnly,
                RootScope::Port(0),
            )?);
        }
        if let Some((occurrence, _)) = decisions.first_key_value() {
            return Err(ContractLoweringError::ConnectorRead {
                detail: format!(
                    "scan connector contract references unknown predicate occurrence {occurrence}"
                ),
            });
        }

        let properties = self.lower_connector_properties(
            &contract.provided_properties,
            &contract.read,
            &connector_values_by_request_ordinal,
        )?;
        let relation = match contract.request.relation() {
            ConnectorReadRelationNeed::Metadata { .. } => {
                let kind = contract.metadata_kind.as_ref().ok_or_else(|| {
                    ContractLoweringError::ConnectorRead {
                        detail: "metadata read has no connector-accepted metadata kind".to_string(),
                    }
                })?;
                let kind = MetadataRelationKind::try_new(kind.as_str()).map_err(|error| {
                    ContractLoweringError::ConnectorRead {
                        detail: error.to_string(),
                    }
                })?;
                Relation::Metadata(MetadataRelation {
                    kind,
                    read: contract.read,
                    selection_digest: contract.selection_digest,
                    schema: relation_schema.into_boxed_slice(),
                    provided_properties: properties.clone(),
                    coverage_evidence: contract.coverage_evidence,
                })
            }
            _ => Relation::Data(DataRelation {
                read: contract.read,
                selection_digest: contract.selection_digest,
                schema: relation_schema.into_boxed_slice(),
                provided_properties: properties.clone(),
            }),
        };
        self.fragment_mut().add_scan(
            node,
            NodeKind::Scan {
                occurrence: scan_occurrence,
                relation: Box::new(relation),
                connector_outputs: connector_outputs.into_boxed_slice(),
                residuals: residuals.into_boxed_slice(),
            },
            output.clone().into_boxed_slice(),
        )?;
        // A scan's columns are called what the statement calls them. Where
        // the statement gave the relation a name, that name is part of it: a
        // self-join reads as `a.k = b.k` only because each side says which one
        // it is. Where it gave none, there is nothing to say and the column
        // is called what it is called.
        Ok(LoweredNode {
            fragment: self.current_fragment,
            node,
            output: output.into_boxed_slice(),
            columns,
            properties,
            display_names: plan
                .output_columns
                .iter()
                .map(|column| match &scan.alias {
                    Some(alias) if !column.is_internal => format!("{alias}.{}", column.name),
                    _ => column.name.clone(),
                })
                .collect::<Vec<_>>()
                .into_boxed_slice(),
        })
    }

    fn allocate_aggregate_call(&mut self) -> Result<AggregateCallId, ContractLoweringError> {
        let call = AggregateCallId::new(self.next_aggregate_call);
        self.next_aggregate_call = self.next_aggregate_call.checked_add(1).ok_or(
            ContractLoweringError::IdentitySpaceExhausted("aggregate call"),
        )?;
        Ok(call)
    }

    fn lower_ordinary_write_layout(
        &mut self,
        source: LoweredNode,
        mut write: SqlWritePlanInput,
    ) -> Result<(LoweredNode, SqlWritePlanInput), ContractLoweringError> {
        let (affinity, max_instances) = match &write.write_layout {
            ConnectorWriteLayoutPreference::PartitionAffinity { inputs, recipe } => {
                (Some((inputs, recipe)), None)
            }
            ConnectorWriteLayoutPreference::Spread(cap) => (None, Some(*cap)),
            _ => return Ok((source, write)),
        };
        require_single_copy_input("Writer exchange", &source.properties)?;
        let projected = self.lower_writer_projection(source, &write)?;
        let (layout_node, source_key) = if let Some((inputs, recipe)) = affinity {
            let inputs = inputs
                .iter()
                .map(|token| {
                    for (field, value) in write
                        .contract
                        .target
                        .fields
                        .iter()
                        .zip(projected.output.iter())
                    {
                        self.work.step()?;
                        if field.token == *token {
                            return Ok(*value);
                        }
                    }
                    Err(invalid_write(
                        "partition-affinity token is absent from writer projection".into(),
                    ))
                })
                .collect::<Result<Vec<_>, _>>()?;
            let (layout_node, source_key) =
                self.lower_write_layout_key(&projected, inputs.into_boxed_slice(), recipe.clone())?;
            (layout_node, Some(source_key))
        } else {
            (projected.node, None)
        };
        let source_types = projected
            .output
            .iter()
            .map(|value| self.value_declared_type_in(projected.fragment, *value))
            .collect::<Result<Vec<_>, _>>()?;
        let edge = self.plan_builder.reserve_edge_id()?;
        let writer_fragment = self.allocate_fragment()?;
        self.write_stage_placements.insert(
            writer_fragment,
            novarocks_physical_plan::StagePlacementPolicy::Spread { max_instances },
        );
        self.current_fragment = writer_fragment;
        let receiver = self.fragment_mut().reserve_node_id()?;
        let imports = projected
            .output
            .iter()
            .copied()
            .zip(source_types)
            .map(|(source_value, ty)| {
                let imported = self
                    .fragment_mut()
                    .add_value(ty, ValueOrigin::ExchangeImport { edge, source_value })?;
                Ok((source_value, imported))
            })
            .collect::<Result<Box<[_]>, ContractLoweringError>>()?;
        let output: Box<[_]> = imports.iter().map(|(_, imported)| *imported).collect();
        let partitioning = match source_key {
            Some(key) => self.write_layout_partitioning(writer_fragment, edge, key)?,
            None => EdgePartitioning {
                source: Distribution::RoundRobin,
                destination: Distribution::RoundRobin,
                source_multiplicity: RowMultiplicity::SingleCopy,
                destination_multiplicity: RowMultiplicity::SingleCopy,
                routing_only: Box::new([]),
            },
        };
        self.fragment_mut().add_exchange_source(
            receiver,
            edge,
            imports.clone(),
            output.clone(),
            partitioning.destination_output_distribution(),
            RowMultiplicity::SingleCopy,
        )?;
        let properties = self
            .fragment_mut()
            .node_output_properties(receiver)
            .expect("the writer exchange source was just inserted")
            .clone();
        let edge_contract = Edge {
            merge_keys: None,
            id: edge,
            role: novarocks_physical_plan::OutputRole::Relational,
            delivery: self.relational_delivery(),
            kind: EdgeKind::Stream,
            source: EdgeSource {
                port: novarocks_physical_plan::FragmentOutputPort::Root,
                fragment: projected.fragment,
                projection: projected.output,
            },
            destination: EdgeDestination {
                fragment: writer_fragment,
                node: receiver,
                receive_mapping: imports,
            },
            partitioning,
        };
        self.work.flush()?;
        self.record_edge(edge_contract)?;

        self.complete_fragment(
            projected.fragment,
            layout_node,
            FragmentSink::Stream { edge },
        )?;
        self.current_fragment = writer_fragment;
        // The edge has already selected and ordered the exact V occurrences.
        write.input = ConnectorWriteInputBinding::RootOutputByOrdinal;
        write.root_output_exprs = None;
        Ok((
            LoweredNode {
                fragment: writer_fragment,
                node: receiver,
                output,
                columns: BTreeMap::new(),
                properties,
                display_names: projected.display_names,
            },
            write,
        ))
    }

    fn lower_write_layout_key(
        &mut self,
        source: &LoweredNode,
        key_inputs: Box<[ValueId]>,
        recipe: ConnectorWriteLayoutRecipeDraft,
    ) -> Result<(NodeId, ValueId), ContractLoweringError> {
        let node = self.fragment_mut().reserve_node_id()?;
        let output_key = self.fragment_mut().add_value(
            ValueType::new(DataType::Int64, false),
            ValueOrigin::NodeOutput {
                node,
                output_ordinal: checked_ordinal("write layout key output", source.output.len())?,
            },
        )?;
        let mut output = source.output.to_vec();
        output.push(output_key);
        self.fragment_mut().add_row_widening(
            node,
            source.node,
            output.into_boxed_slice(),
            NodeKind::WriteLayoutKey {
                key_inputs,
                output_key,
            },
        )?;
        self.plan_builder
            .add_write_layout(source.fragment, node, recipe)?;
        Ok((node, output_key))
    }

    fn write_layout_partitioning(
        &mut self,
        writer_fragment: FragmentId,
        edge: EdgeId,
        source_key: ValueId,
    ) -> Result<EdgePartitioning, ContractLoweringError> {
        let destination_key = self.fragment_mut().add_value(
            ValueType::new(DataType::Int64, false),
            ValueOrigin::ExchangeImport {
                edge,
                source_value: source_key,
            },
        )?;
        let scheme = self.write_hash_scheme(writer_fragment)?;
        Ok(EdgePartitioning {
            source: Distribution::Hash {
                keys: Box::new([source_key]),
                scheme: scheme.clone(),
            },
            destination: Distribution::Hash {
                keys: Box::new([destination_key]),
                scheme,
            },
            source_multiplicity: RowMultiplicity::SingleCopy,
            destination_multiplicity: RowMultiplicity::SingleCopy,
            routing_only: Box::new([(source_key, destination_key)]),
        })
    }

    fn lower_table_writer(
        &mut self,
        source: LoweredNode,
        required_distribution: Distribution,
        write: SqlWritePlanInput,
        ordinal: WriteTargetOrdinal,
        auxiliary: &WriterAuxiliaryPlan,
        handle: std::sync::Arc<novarocks_connector_types::ConnectorEncodedPayload>,
    ) -> Result<LoweredNode, ContractLoweringError> {
        if source.fragment != self.current_fragment {
            return Err(ContractLoweringError::UnexpectedFragment {
                node: "TableWriter",
                expected: self.current_fragment,
                actual: source.fragment,
            });
        }
        require_single_copy_input("TableWriter", &source.properties)?;
        if source.properties.distribution == Distribution::Broadcast {
            return Err(invalid_write(
                "table writer cannot consume a replicated input distribution".to_string(),
            ));
        }
        let projected = self.lower_writer_projection(source, &write)?;
        if projected.output.len() != write.contract.target.fields.len()
            || projected.output.len() != write.contract.input_columns.len()
        {
            return Err(invalid_write(format!(
                "write target/input/projected arity differs: target={}, input={}, projected={}",
                write.contract.target.fields.len(),
                write.contract.input_columns.len(),
                projected.output.len()
            )));
        }

        let node = self.fragment_mut().reserve_node_id()?;
        let relation = self.writer_relation_schema(
            node,
            auxiliary.schema().contract_version(),
            auxiliary.schema().arrow_schema().fields(),
            &auxiliary.schema().slot_ids(),
            Some(auxiliary.schema()),
        )?;
        let LoweredWriterRelation {
            schema: output_schema,
            output,
            values_by_slot: output_slots,
        } = relation;
        if output_schema.revision != WRITER_MULTIPLEX_SCHEMA_REVISION {
            return Err(invalid_write(
                "writer multiplex schema revision differs".into(),
            ));
        }

        let target_fields = write
            .contract
            .target
            .fields
            .iter()
            .zip(&write.contract.input_columns)
            .zip(projected.output.iter())
            .enumerate()
            .map(|(field_ordinal, ((target, input), value))| {
                if target.column.data_type != input.data_type
                    || target.column.nullable != input.nullable
                {
                    return Err(invalid_write(format!(
                        "write target field {field_ordinal} type differs from its input contract"
                    )));
                }
                let ty = column_value_type(input, self.control)?;
                let projected_value = self.fragment_mut().add_value(
                    ty.clone(),
                    ValueOrigin::WriterDerived {
                        writer_node: node,
                        kind: WriterDerivedKind::ProjectedInput,
                    },
                )?;
                Ok(WriterTargetField {
                    storage_type: target.storage_type.clone(),
                    token: target.token,
                    provider_name: target.column.name.clone().into(),
                    input: *value,
                    projected: projected_value,
                    // Stated in the plan's own vocabulary, like every other
                    // type it carries: the connector's decoration belongs to
                    // the contract the field was frozen from, not to the plan.
                    ty,
                    hidden: target.is_hidden,
                })
            })
            .collect::<Result<Vec<_>, _>>()?;

        let partial = auxiliary.partial_for(ordinal).map_err(invalid_write)?;
        let partial_aggregates = partial
            .calls()
            .iter()
            .enumerate()
            .map(|(call_ordinal, call)| {
                let input_index = usize::try_from(call.input_slot_id().saturating_sub(1))
                    .map_err(|_| invalid_write("writer input slot is outside host range".into()))?;
                if call.input_slot_id() == 0 {
                    return Err(invalid_write("writer input slot is zero".into()));
                }
                let input = target_fields
                    .get(input_index)
                    .map(|field| field.projected)
                    .ok_or_else(|| {
                        invalid_write(format!(
                            "writer aggregate input slot {} is outside the exact input",
                            call.input_slot_id()
                        ))
                    })?;
                let output = output_slots
                    .get(&call.intermediate_slot_id())
                    .copied()
                    .ok_or_else(|| {
                        invalid_write("writer aggregate output slot is unknown".into())
                    })?;
                let phase = AggregatePhase::Partial;
                let logical = self.capture_aggregate_source(&call.source)?;
                let captured = logical
                    .captured()
                    .ok_or(ContractLoweringError::InvalidAggregate {
                        detail: "writer update lacks its original logical request",
                    });
                self.work.step()?;
                let captured = captured?;
                let canonical = self.author_canonical_writer_update(captured, input)?;
                let binding = lower_writer_aggregate_binding_from_selection(
                    call.resolved(),
                    canonical.selected(),
                    phase,
                )?;
                let output_type = self.value_declared_type_in(self.current_fragment, output)?;
                let state = binding
                    .intermediate_type()
                    .ok_or_else(|| invalid_write("writer aggregate has no state".into()))?;
                let domain_matches = state
                    .same_shared_value_domain_observed(&output_type, || {
                        self.work.step().map_err(ContractLoweringError::from)
                    })?;
                let nullable_matches = !state.nullable() || output_type.nullable();
                self.work.step()?;
                if !domain_matches || !nullable_matches {
                    return Err(invalid_write(
                        "canonical writer state differs from its original auxiliary slot".into(),
                    ));
                }
                let site = novarocks_physical_plan::PhysicalCallSite::WriterPartial {
                    node,
                    call: checked_ordinal("writer partial call", call_ordinal)?,
                };
                self.record_aggregate_source(
                    site,
                    LoweredAggregateSourceEntry {
                        logical,
                        canonical: Some(canonical),
                        phase,
                        runtime: AggregateRuntimeDemand::Update,
                        target: AggregateSourceTarget::Writer(output),
                    },
                )?;
                let endpoint = self.state_endpoint(node, output);
                self.call_sources
                    .state_sources
                    .emission_observed(endpoint, site, &mut self.work)
                    .map_err(Self::state_source_error)?;
                Ok(WriterAggregateCall {
                    input,
                    binding,
                    output,
                })
            })
            .collect::<Result<Vec<_>, ContractLoweringError>>()?;

        // A writer publishes the complete shared auxiliary schema, including
        // channels for which this target has no original partial call. Record
        // that exact omission separately from an unknown state source.
        for (ordinal, field) in output_schema.fields.iter().enumerate() {
            let auxiliary = field.role == WriterRelationFieldRole::Auxiliary;
            self.work.step()?;
            if !auxiliary {
                continue;
            }
            let endpoint = self.state_endpoint(node, field.value);
            if !self
                .call_sources
                .state_sources
                .contains_observed(endpoint, &mut self.work)
                .map_err(Self::state_source_error)?
            {
                self.call_sources
                    .state_sources
                    .writer_no_contribution_observed(
                        endpoint,
                        checked_ordinal("writer auxiliary schema field", ordinal)?,
                        &mut self.work,
                    )
                    .map_err(Self::state_source_error)?;
            }
        }

        self.fragment_mut().add_row_consuming(
            node,
            Box::from([projected.node]),
            RequiredInputs::Exact(Box::new([PhysicalProperties {
                local: novarocks_physical_plan::LocalLayout::Unknown,
                distribution: required_distribution.clone(),
                row_multiplicity: RowMultiplicity::SingleCopy,
                ordering: Box::default(),
            }])),
            Distribution::Unconstrained,
            output.clone(),
            NodeKind::TableWriter {
                target: WriterTarget {
                    handle,
                    write_target_ordinal: ordinal,
                    input: projected.output,
                    required_distribution,
                    target_fields: target_fields.into_boxed_slice(),
                    output_schema,
                    partial_aggregates: partial_aggregates.into_boxed_slice(),
                },
            },
        )?;
        let properties = self
            .fragment_mut()
            .node_output_properties(node)
            .expect("the writer was just inserted")
            .clone();
        Ok(LoweredNode {
            fragment: self.current_fragment,
            node,
            output,
            columns: BTreeMap::new(),
            properties,
            display_names: auxiliary
                .schema()
                .arrow_schema()
                .fields()
                .iter()
                .map(|field| field.name().clone())
                .collect::<Vec<_>>()
                .into_boxed_slice(),
        })
    }

    fn lower_writer_projection(
        &mut self,
        source: LoweredNode,
        write: &SqlWritePlanInput,
    ) -> Result<LoweredNode, ContractLoweringError> {
        let width = write.contract.input_columns.len();
        // Preserve V when the original W/T declaration permits assignment.
        // The writer checks reachable required values and constructs W. Only
        // an ordinary value conversion needs another source projection.
        let mut source_matches_target = source.output.len() == width;
        if source_matches_target {
            for (field_ordinal, (value, column)) in source
                .output
                .iter()
                .zip(&write.contract.input_columns)
                .enumerate()
            {
                let ty = self.value_declared_type_in(source.fragment, *value)?;
                let target = column_value_type(column, self.control)?;
                let field = write
                    .contract
                    .target
                    .fields
                    .get(field_ordinal)
                    .ok_or_else(|| {
                        invalid_write("writer projection has no original target occurrence".into())
                    })?;
                let related =
                    novarocks_scalar_types::CheckedWriteInputProjection::try_new_observed(
                        ty.typed_binding().borrowed(),
                        target.typed_binding().borrowed(),
                        field
                            .storage_type
                            .as_ref()
                            .map(|storage| storage.typed_binding().borrowed()),
                        || {
                            self.control
                                .checkpoint(CompilePhase::LowerProgram, 1)
                                .map_err(ContractLoweringError::from)
                        },
                    )?
                    .is_some();
                if !related {
                    source_matches_target = false;
                    break;
                }
            }
        }
        if write.root_output_exprs.is_none()
            && matches!(write.input, ConnectorWriteInputBinding::RootOutputByOrdinal)
            && source_matches_target
        {
            return Ok(source);
        }
        let node = self.fragment_mut().reserve_node_id()?;
        let mut expressions = Vec::with_capacity(width);
        let mut output = Vec::with_capacity(width);
        if let Some(root_expressions) = &write.root_output_exprs {
            if root_expressions.len() != width {
                return Err(ContractLoweringError::ArityMismatch {
                    context: "TableWriter root projection",
                    expected: width,
                    actual: root_expressions.len(),
                });
            }
            for (ordinal, (expression, column)) in root_expressions
                .iter()
                .zip(&write.contract.input_columns)
                .enumerate()
            {
                let expected = column_value_type(column, self.control)?;
                let actual = expression_type(expression);
                let field = write.contract.target.fields.get(ordinal).ok_or_else(|| {
                    invalid_write("writer root expression has no original target occurrence".into())
                })?;
                let related =
                    novarocks_scalar_types::CheckedWriteInputProjection::try_new_observed(
                        actual.typed_binding().borrowed(),
                        expected.typed_binding().borrowed(),
                        field
                            .storage_type
                            .as_ref()
                            .map(|storage| storage.typed_binding().borrowed()),
                        || {
                            self.control
                                .checkpoint(CompilePhase::LowerProgram, 1)
                                .map_err(ContractLoweringError::from)
                        },
                    )?
                    .is_some();
                if !related {
                    return Err(ContractLoweringError::ExpressionTypeMismatch {
                        context: format!("TableWriter root projection {ordinal}"),
                        expected,
                        actual,
                    });
                }
                let expression_id = self.lower_expression(node, expression, &source.columns)?;
                let expression_root = self.root_definition(
                    node,
                    expression_id,
                    EvaluationDemand::Value,
                    RootScope::Port(0),
                )?;
                let value = match identity_column_ref(expression) {
                    Some(column_id) => source
                        .columns
                        .get(&column_id)
                        .copied()
                        .ok_or(ContractLoweringError::UnknownColumnReference(column_id))?,
                    None => {
                        let ty = published_value_type(
                            &expression_type(expression),
                            &self.expression_value_type(node, expression_id)?,
                        );
                        self.fragment_mut().add_value(
                            ty,
                            ValueOrigin::Expr {
                                node,
                                root: expression_root,
                            },
                        )?
                    }
                };
                expressions.push((expression_root, value));
                output.push(value);
            }
        } else {
            let ordinals: Vec<usize> = match &write.input {
                ConnectorWriteInputBinding::RootOutputByOrdinal => {
                    (0..source.output.len()).collect()
                }
                ConnectorWriteInputBinding::OutputOrdinals(ordinals) => ordinals.clone(),
            };
            if ordinals.len() != width {
                return Err(ContractLoweringError::ArityMismatch {
                    context: "TableWriter ordinal projection",
                    expected: width,
                    actual: ordinals.len(),
                });
            }
            for (field_ordinal, source_ordinal) in ordinals.into_iter().enumerate() {
                let value = source.output.get(source_ordinal).copied().ok_or_else(|| {
                    invalid_write(format!(
                        "writer input source ordinal {source_ordinal} is outside {} outputs",
                        source.output.len()
                    ))
                })?;
                // Keep the writer target's exact authored column type, shared
                // by the conversion and its final frozen input binding.
                let ty =
                    column_value_type(&write.contract.input_columns[field_ordinal], self.control)?;
                let source_ty = self.value_declared_type_in(source.fragment, value)?;
                // Compare this exact target occurrence with actual V before
                // considering ordinary conversion. W stays independently
                // declared at the writer.
                let field = write
                    .contract
                    .target
                    .fields
                    .get(field_ordinal)
                    .ok_or_else(|| {
                        invalid_write(
                            "writer ordinal projection has no original target occurrence".into(),
                        )
                    })?;
                let related =
                    novarocks_scalar_types::CheckedWriteInputProjection::try_new_observed(
                        source_ty.typed_binding().borrowed(),
                        ty.typed_binding().borrowed(),
                        field
                            .storage_type
                            .as_ref()
                            .map(|storage| storage.typed_binding().borrowed()),
                        || {
                            self.control
                                .checkpoint(CompilePhase::LowerProgram, 1)
                                .map_err(ContractLoweringError::from)
                        },
                    )?
                    .is_some();
                if related {
                    // The selected writer assignment owns V -> W construction.
                    // Keep both the real source promise and its original ID.
                    let expression = self.add_unscoped_expression(
                        node,
                        source_ty.clone(),
                        ContractExprKind::input(value),
                    )?;
                    let expression_root = self.root_definition(
                        node,
                        expression,
                        EvaluationDemand::Value,
                        RootScope::Port(0),
                    )?;
                    expressions.push((expression_root, value));
                    output.push(value);
                } else {
                    // The target's type is not the statement's, so the plan
                    // says how one becomes the other rather than leaving the
                    // writer to decide.
                    let read = self.add_unscoped_expression(
                        node,
                        source_ty.clone(),
                        ContractExprKind::input(value),
                    )?;
                    // A conversion changes what a value is, not whether it is
                    // there: a null converts to a null. So the converted value
                    // admits one wherever the source did, and whether the
                    // target column accepts that is the writer's to enforce.
                    let converted_ty = (ty.clone())
                        .with_nullable(source_ty.nullable() || ty.nullable())
                        .expect("validated root NULL contract");
                    let expression = self.convert_expression_to(
                        node,
                        read,
                        &converted_ty,
                        novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
                        None,
                    )?;
                    let expression_root = self.root_definition(
                        node,
                        expression,
                        EvaluationDemand::Value,
                        RootScope::Port(0),
                    )?;
                    let converted = self.fragment_mut().add_value(
                        converted_ty,
                        ValueOrigin::Expr {
                            node,
                            root: expression_root,
                        },
                    )?;
                    expressions.push((expression_root, converted));
                    output.push(converted);
                }
            }
        }
        self.record_state_projection(node, &source, &expressions)?;
        self.fragment_mut().add_project(
            node,
            source.node,
            expressions.into_boxed_slice(),
            output.clone().into_boxed_slice(),
        )?;
        let properties = self
            .fragment_mut()
            .node_output_properties(node)
            .expect("the writer projection was just inserted")
            .clone();
        Ok(LoweredNode {
            fragment: source.fragment,
            node,
            output: output.into_boxed_slice(),
            columns: BTreeMap::new(),
            properties,
            display_names: write
                .contract
                .input_columns
                .iter()
                .map(|column| column.name.clone())
                .collect::<Vec<_>>()
                .into_boxed_slice(),
        })
    }

    fn writer_relation_schema(
        &mut self,
        owner: NodeId,
        revision: u32,
        fields: &arrow::datatypes::Fields,
        slot_ids: &[u32],
        auxiliary: Option<&novarocks_connector_api::connector::write_stack::WriterMultiplexSchema>,
    ) -> Result<LoweredWriterRelation, ContractLoweringError> {
        if fields.len() != slot_ids.len() {
            return Err(invalid_write(
                "writer schema field/slot arity differs".into(),
            ));
        }
        let mut output = Vec::with_capacity(fields.len());
        let mut by_slot = BTreeMap::new();
        let mut relation_fields = Vec::with_capacity(fields.len());
        for (index, (field, slot)) in fields.iter().zip(slot_ids).enumerate() {
            let role = match index {
                0 => WriterRelationFieldRole::Kind,
                1 => WriterRelationFieldRole::TargetOrdinal,
                2 => WriterRelationFieldRole::RowCount,
                3 => WriterRelationFieldRole::CommitFragment,
                _ => WriterRelationFieldRole::Auxiliary,
            };
            let kind = match role {
                WriterRelationFieldRole::Kind => WriterDerivedKind::RelationKind,
                WriterRelationFieldRole::TargetOrdinal => WriterDerivedKind::WriteTargetOrdinal,
                WriterRelationFieldRole::RowCount => WriterDerivedKind::AffectedRows,
                WriterRelationFieldRole::CommitFragment => WriterDerivedKind::CommitFragment,
                WriterRelationFieldRole::Auxiliary => WriterDerivedKind::RelationAuxiliary,
            };
            self.work.step()?;
            let ty = match auxiliary {
                Some(schema) => writer_multiplex_value(schema, index, self.control)?,
                // Root fields are authored by the fixed SPI purpose, not a
                // connector/source field importer.
                None => ValueType::new(field.data_type().clone(), field.is_nullable()),
            };
            let value = self.fragment_mut().add_value(
                ty.clone(),
                ValueOrigin::WriterDerived {
                    writer_node: owner,
                    kind,
                },
            )?;
            if by_slot.insert(*slot, value).is_some() {
                return Err(invalid_write("writer schema repeats a slot".into()));
            }
            output.push(value);
            relation_fields.push(WriterRelationField {
                value,
                name: field.name().clone().into_boxed_str(),
                ty,
                role,
            });
        }
        Ok(LoweredWriterRelation {
            schema: WriterRelationSchema {
                revision,
                fields: relation_fields.into_boxed_slice(),
            },
            output: output.into_boxed_slice(),
            values_by_slot: by_slot,
        })
    }

    fn write_hash_scheme(
        &mut self,
        fragment: FragmentId,
    ) -> Result<HashPartitionScheme, ContractLoweringError> {
        let mut scheme = self.allocate_hash_scheme()?;
        scheme.definition.algorithm =
            novarocks_scalar_types::PartitionHashAlgorithm::HierarchicalV1;
        // Writer instance counts are independent of pipeline DOP.
        scheme.count.admissible = PartitionCountDomain {
            min: 1,
            max: novarocks_physical_plan::MAX_PARTITION_COUNT,
            requires_power_of_two: false,
        };
        let fragment = fragment.get().to_be_bytes();
        scheme.space = PartitionSpaceId::try_new(partition_identity_digest(
            b"novarocks.uea5.partition-space.v1",
            self.plan_version,
            &[b"sql-write-hierarchical-v1", &fragment],
        ))
        .map_err(|error| invalid_write(error.to_string()))?;
        scheme.count.id = PartitionCountParameterId::try_new(partition_identity_digest(
            b"novarocks.uea5.partition-count.v1",
            self.plan_version,
            &[b"sql-write-hierarchical-v1", &fragment],
        ))
        .map_err(|error| invalid_write(error.to_string()))?;
        Ok(scheme)
    }

    fn lower_position_shard_writer_source(
        &mut self,
        ordinal: WriteTargetOrdinal,
        group: &PendingPositionGroup,
    ) -> Result<LoweredNode, ContractLoweringError> {
        self.current_fragment = group.fragment;
        let node = self.fragment_mut().reserve_node_id()?;
        let mut values = Vec::new();
        let mut types = Vec::new();
        for (ordinal, column) in group.writer.contract.input_columns.iter().enumerate() {
            self.work.step()?;
            let ty = column_value_type(column, self.control)?;
            let output_ordinal = u32::try_from(ordinal)
                .map_err(|_| invalid_write("position shard output ordinal exceeds u32".into()))?;
            let value = self.fragment_mut().add_value(
                ty.clone(),
                ValueOrigin::NodeOutput {
                    node,
                    output_ordinal,
                },
            )?;
            values.push(value);
            types.push(ty);
        }
        let &[
            file,
            spec_id,
            partition,
            driver_ordinal,
            high32,
            container_key,
            index,
            count,
            bitmap,
        ] = values.as_slice()
        else {
            return Err(invalid_write(
                "position shard writer requires nine inputs".into(),
            ));
        };
        let (receivers, inputs): (Vec<_>, Vec<_>) = group.routes.iter().copied().unzip();
        self.fragment_mut().add_row_consuming(
            node,
            receivers.into_boxed_slice(),
            RequiredInputs::AsProduced,
            Distribution::Hash {
                keys: Box::new([file]),
                scheme: group.scheme.clone(),
            },
            values.clone().into_boxed_slice(),
            NodeKind::PositionShard(PositionShardAggregation {
                group: group.group,
                target: ordinal,
                inputs: inputs.into_boxed_slice(),
                output: PositionShardOutput {
                    file,
                    spec_id,
                    partition,
                    driver_ordinal,
                    high32,
                    container_key,
                    index,
                    count,
                    bitmap,
                },
            }),
        )?;

        let edge = self.plan_builder.reserve_edge_id()?;
        self.complete_fragment(group.fragment, node, FragmentSink::Stream { edge })?;
        let fragment = self.allocate_fragment()?;
        self.current_fragment = fragment;
        let receiver = self.fragment_mut().reserve_node_id()?;
        let mut mapping = Vec::with_capacity(values.len());
        let mut imported = Vec::with_capacity(values.len());
        for (&source_value, ty) in values.iter().zip(types) {
            self.work.step()?;
            let value = self
                .fragment_mut()
                .add_value(ty, ValueOrigin::ExchangeImport { edge, source_value })?;
            mapping.push((source_value, value));
            imported.push(value);
        }
        self.fragment_mut().add_exchange_source(
            receiver,
            edge,
            mapping.clone().into_boxed_slice(),
            imported.clone().into_boxed_slice(),
            Distribution::Singleton,
            RowMultiplicity::SingleCopy,
        )?;
        let edge_contract = Edge {
            merge_keys: None,
            id: edge,
            role: novarocks_physical_plan::OutputRole::PositionShards {
                group: group.group,
                target: ordinal,
            },
            delivery: novarocks_physical_plan::DeliveryRequirement::MustDrain,
            kind: EdgeKind::Stream,
            source: EdgeSource {
                fragment: group.fragment,
                port: novarocks_physical_plan::FragmentOutputPort::Root,
                projection: values.into_boxed_slice(),
            },
            destination: EdgeDestination {
                fragment,
                node: receiver,
                receive_mapping: mapping.into_boxed_slice(),
            },
            partitioning: EdgePartitioning {
                source: Distribution::Singleton,
                source_multiplicity: RowMultiplicity::SingleCopy,
                destination: Distribution::Singleton,
                destination_multiplicity: RowMultiplicity::SingleCopy,
                routing_only: Box::default(),
            },
        };
        self.work.flush()?;
        self.record_edge(edge_contract)?;

        Ok(LoweredNode {
            fragment,
            node: receiver,
            output: imported.into_boxed_slice(),
            columns: BTreeMap::new(),
            properties: self
                .fragment_mut()
                .node_output_properties(receiver)
                .expect("the exchange source was just inserted")
                .clone(),
            display_names: group
                .writer
                .contract
                .input_columns
                .iter()
                .map(|column| column.name.clone())
                .collect(),
        })
    }

    fn lower_change_stream_writers(
        &mut self,
        source: LoweredNode,
        dag: ChangeStreamWriteDagSpec,
        auxiliary: &WriterAuxiliaryPlan,
        targets: &mut FinalizedWriteTargetSet,
    ) -> Result<LoweredChangeStreamWriters, ContractLoweringError> {
        let effect = source
            .output
            .get(dag.effect_output_ordinal)
            .copied()
            .ok_or_else(|| invalid_write("change-stream effect ordinal is out of range".into()))?;
        let source_fragment = source.fragment;
        let mut router_root = source.node;
        let mut router_routes = Vec::with_capacity(dag.routes.len());
        let mut writers = BTreeMap::new();
        let mut groups = BTreeMap::<WriteTargetOrdinal, PendingPositionGroup>::new();
        for mut route in dag.routes {
            self.work.step()?;
            let edge = self.plan_builder.reserve_edge_id()?;
            let ordinal = route.write_target_ordinal;
            use crate::planner::distributed::write::contract::SqlWriteSinkMode;
            let when_true = match route.sink.contract.mode {
                SqlWriteSinkMode::PositionDeletes | SqlWriteSinkMode::DeletionVectors => dag
                    .old_row_selection
                    .map(|index| {
                        source.output.get(index).copied().ok_or_else(|| {
                            invalid_write("MERGE old row selection is out of range".into())
                        })
                    })
                    .transpose()?,
                _ => None,
            };
            let materialization = route.sink.position_materialization.take();
            let writer_fragment = if let Some(group) = &materialization {
                match groups.entry(ordinal) {
                    std::collections::btree_map::Entry::Occupied(entry) => entry.get().fragment,
                    std::collections::btree_map::Entry::Vacant(entry) => {
                        let fragment = self.allocate_fragment()?;
                        entry.insert(PendingPositionGroup {
                            fragment,
                            group: group.id(),
                            scheme: self.write_hash_scheme(fragment)?,
                            routes: Vec::with_capacity(group.routes().len()),
                            writer: route.sink.clone(),
                        });
                        fragment
                    }
                }
            } else {
                self.allocate_fragment()?
            };
            let raw_fields = materialization
                .as_ref()
                .map(|group| group.raw_input().fields_iter().collect::<Vec<_>>());
            let mut projection = Vec::with_capacity(route.input_ordinals.len());
            let mut route_mapping = Vec::with_capacity(route.input_ordinals.len());
            let mut typed_sources = Vec::with_capacity(route.input_ordinals.len());
            for (route_input_ordinal, input) in route.input_ordinals.iter().enumerate() {
                let source_ordinal = usize::try_from(input.input_ordinal()).map_err(|_| {
                    invalid_write("change-stream input ordinal is outside host range".into())
                })?;
                let source_value = source.output.get(source_ordinal).copied().ok_or_else(|| {
                    invalid_write(format!(
                        "change-stream route input ordinal {source_ordinal} is out of range"
                    ))
                })?;
                let (target_name, target_type, storage_type) = if let Some(fields) = &raw_fields {
                    let field = fields.get(route_input_ordinal).ok_or_else(|| {
                        invalid_write("position contribution input/schema arity differs".into())
                    })?;
                    let ty = field.execution_type().cloned().ok_or_else(|| {
                        invalid_write(
                            "position contribution field has no execution declaration".into(),
                        )
                    })?;
                    (field.field().name().as_str(), ty, None)
                } else {
                    let target_field = route
                        .sink
                        .contract
                        .target
                        .fields
                        .get(route_input_ordinal)
                        .filter(|field| field.token == input.token())
                        .ok_or_else(|| {
                            invalid_write("change-stream route has no original target field".into())
                        })?;
                    let input_column = route
                        .sink
                        .contract
                        .input_columns
                        .get(route_input_ordinal)
                        .ok_or_else(|| {
                        invalid_write("change-stream route input/schema arity differs".into())
                    })?;
                    (
                        input_column.name.as_str(),
                        column_value_type(input_column, self.control)?,
                        target_field.storage_type.as_ref(),
                    )
                };
                projection.push(source_value);
                route_mapping.push((input.token(), source_value));
                // The exchange retains V and its real nullability. The
                // selected table writer checks required values and builds W
                // from the exact W/T declaration. Position contributions
                // are raw inputs to a shard, with no writer assignment here.
                let source_type = self.value_declared_type_in(source_fragment, source_value)?;
                let mut check = || self.work.step().map_err(ContractLoweringError::from);
                let matches = if raw_fields.is_some() {
                    source_type.same_physical_binding_ignoring_root_nullability_observed(
                        &target_type,
                        &mut check,
                    )?
                } else {
                    novarocks_scalar_types::CheckedWriteInputProjection::try_new_observed(
                        source_type.typed_binding().borrowed(),
                        target_type.typed_binding().borrowed(),
                        storage_type.map(|ty| ty.typed_binding().borrowed()),
                        &mut check,
                    )?
                    .is_some()
                };
                if !matches {
                    return Err(invalid_write(format!(
                        "change-stream route input {route_input_ordinal} source ordinal {source_ordinal} `{}` type {:?} differs from route field `{}` type {:?}; producer=[{}]",
                        source
                            .display_names
                            .get(source_ordinal)
                            .map(String::as_str)
                            .unwrap_or("?"),
                        source_type,
                        target_name,
                        target_type,
                        source.display_names.join(", "),
                    )));
                }
                typed_sources.push((source_value, source_type));
            }
            if materialization.is_none()
                && route
                    .sink
                    .contract
                    .target
                    .fields
                    .iter()
                    .map(|field| field.token)
                    .ne(route.input_ordinals.iter().map(|input| input.token()))
            {
                return Err(invalid_write(
                    "change-stream route token order differs from its writer target".into(),
                ));
            }
            route
                .requirements
                .validate()
                .map_err(|error| invalid_write(error.to_string()))?;
            let map_tokens = |tokens: &[novarocks_connector_types::ConnectorWriteFieldToken],
                              work: &mut CompileCheckpoints<'_>|
             -> Result<Vec<ValueId>, ContractLoweringError> {
                let mut values = Vec::new();
                work.flush()?;
                values
                    .try_reserve_exact(tokens.len())
                    .map_err(|_| CompileControlError::ResourceExhausted)?;
                for token in tokens {
                    let mut found = None;
                    for (actual, value) in &route_mapping {
                        work.step()?;
                        if actual == token {
                            found = Some(*value);
                            break;
                        }
                    }
                    values.push(found.ok_or_else(|| {
                        invalid_write(
                            "write requirement token is absent from the exact route input mapping"
                                .into(),
                        )
                    })?);
                }
                Ok(values)
            };
            let colocation = match &route.requirements.colocation {
                novarocks_connector_api::connector::write_stack::ConnectorWriteColocation::None => {
                    novarocks_physical_plan::WriteColocation::None
                }
                novarocks_connector_api::connector::write_stack::ConnectorWriteColocation::Singleton => {
                    novarocks_physical_plan::WriteColocation::Singleton
                }
                novarocks_connector_api::connector::write_stack::ConnectorWriteColocation::ByKey(tokens) => {
                    novarocks_physical_plan::WriteColocation::ByKey(
                        map_tokens(tokens, &mut self.work)?.into_boxed_slice(),
                    )
                }
            };
            let mut source_layout_key = None;
            let layout = match &route.requirements.layout {
                ConnectorWriteLayoutPreference::None
                | ConnectorWriteLayoutPreference::Spread(_) => {
                    novarocks_physical_plan::WriteLayoutPreference::None
                }
                ConnectorWriteLayoutPreference::ClusterBy(tokens) => {
                    novarocks_physical_plan::WriteLayoutPreference::ClusterBy(
                        map_tokens(tokens, &mut self.work)?.into_boxed_slice(),
                    )
                }
                ConnectorWriteLayoutPreference::PartitionAffinity { inputs, recipe } => {
                    if router_root != source.node {
                        return Err(invalid_write(
                            "change-stream router already owns a write layout key".into(),
                        ));
                    }
                    let values = map_tokens(inputs, &mut self.work)?.into_boxed_slice();
                    self.current_fragment = source_fragment;
                    let (node, key) =
                        self.lower_write_layout_key(&source, values.clone(), recipe.clone())?;
                    router_root = node;
                    source_layout_key = Some(key);
                    novarocks_physical_plan::WriteLayoutPreference::PartitionAffinity(values)
                }
            };
            let requirements =
                novarocks_physical_plan::WriteRouteRequirements { colocation, layout };

            self.write_stage_placements.insert(
                writer_fragment,
                match &requirements.colocation {
                    novarocks_physical_plan::WriteColocation::Singleton => {
                        novarocks_physical_plan::StagePlacementPolicy::Singleton
                    }
                    novarocks_physical_plan::WriteColocation::None
                    | novarocks_physical_plan::WriteColocation::ByKey(_) => {
                        novarocks_physical_plan::StagePlacementPolicy::Spread {
                            max_instances: None,
                        }
                    }
                },
            );
            self.current_fragment = writer_fragment;
            let receiver = self.fragment_mut().reserve_node_id()?;
            let mut imports = Vec::with_capacity(projection.len());
            let mut imported = Vec::with_capacity(projection.len());
            let mut source_to_import = BTreeMap::new();
            for (source_value, ty) in typed_sources {
                // Every target-field occurrence retains its own declaration,
                // even when two fields project the same producer value.
                let destination = self.fragment_mut().add_value(
                    ty.clone(),
                    ValueOrigin::ExchangeImport { edge, source_value },
                )?;
                source_to_import
                    .entry(source_value)
                    .or_insert((destination, ty));
                imports.push((source_value, destination));
                imported.push(destination);
            }
            let (source_distribution, destination_distribution) = match &requirements.colocation {
                novarocks_physical_plan::WriteColocation::None => {
                    (Distribution::RoundRobin, Distribution::RoundRobin)
                }
                novarocks_physical_plan::WriteColocation::Singleton => {
                    (Distribution::Singleton, Distribution::Singleton)
                }
                novarocks_physical_plan::WriteColocation::ByKey(keys) => {
                    let scheme = match groups.get(&ordinal) {
                        Some(group) => group.scheme.clone(),
                        None => self.write_hash_scheme(writer_fragment)?,
                    };
                    let destination_keys = keys.iter().map(|key| {
                        self.work.step()?;
                        source_to_import.get(key).map(|(value, _)| *value)
                            .ok_or_else(|| invalid_write("write colocation value is absent from the exact exchange mapping".into()))
                    }).collect::<Result<Vec<_>, _>>()?;
                    (
                        Distribution::Hash {
                            keys: keys.clone(),
                            scheme: scheme.clone(),
                        },
                        Distribution::Hash {
                            keys: destination_keys.into_boxed_slice(),
                            scheme,
                        },
                    )
                }
            };
            let partitioning = match source_layout_key {
                Some(key) => self.write_layout_partitioning(writer_fragment, edge, key)?,
                None => EdgePartitioning {
                    source: source_distribution,
                    source_multiplicity: RowMultiplicity::SingleCopy,
                    destination: destination_distribution,
                    destination_multiplicity: RowMultiplicity::SingleCopy,
                    routing_only: Box::default(),
                },
            };
            let receiver_distribution = partitioning.destination_output_distribution();
            self.fragment_mut().add_exchange_source(
                receiver,
                edge,
                imports.clone().into_boxed_slice(),
                imported.clone().into_boxed_slice(),
                receiver_distribution.clone(),
                RowMultiplicity::SingleCopy,
            )?;
            let receiver_properties = self
                .fragment_mut()
                .node_output_properties(receiver)
                .expect("the exchange source was just inserted")
                .clone();
            let edge_contract = Edge {
                merge_keys: None,
                id: edge,
                role: novarocks_physical_plan::OutputRole::ConnectorRoute {
                    target: route.write_target_ordinal,
                },
                delivery: novarocks_physical_plan::DeliveryRequirement::MustDrain,
                kind: EdgeKind::ChangeStreamRouter,
                source: EdgeSource {
                    port: novarocks_physical_plan::FragmentOutputPort::Root,
                    fragment: source_fragment,
                    projection: projection.clone().into_boxed_slice(),
                },
                destination: EdgeDestination {
                    fragment: writer_fragment,
                    node: receiver,
                    receive_mapping: imports.into_boxed_slice(),
                },
                partitioning,
            };
            self.work.flush()?;
            self.record_edge(edge_contract)?;
            self.work.flush()?;

            self.work.step()?;
            router_routes.push(ContractChangeStreamRoute {
                when_true,
                route_id: route.route_id,
                write_target_ordinal: route.write_target_ordinal,
                accepted_effects: route.accepted_effects.into_boxed_slice(),
                input_mapping: route_mapping.into_boxed_slice(),
                requirements,
                edge,
            });
            if let Some(group) = groups.get_mut(&ordinal) {
                let &[file, position, spec_id, partition] = imported.as_slice() else {
                    return Err(invalid_write(
                        "position contribution requires four inputs".into(),
                    ));
                };
                group.routes.push((
                    receiver,
                    PositionShardInput {
                        route: route.route_id,
                        file,
                        position,
                        spec_id,
                        partition,
                    },
                ));
                continue;
            }
            let writer_source = LoweredNode {
                fragment: writer_fragment,
                node: receiver,
                output: imported.into_boxed_slice(),
                columns: BTreeMap::new(),
                properties: receiver_properties,
                display_names: route
                    .sink
                    .contract
                    .input_columns
                    .iter()
                    .map(|column| column.name.clone())
                    .collect::<Vec<_>>()
                    .into_boxed_slice(),
            };
            if route.sink.root_output_exprs.is_some() {
                return Err(invalid_write(
                    "change-stream route cannot apply a second writer projection".into(),
                ));
            }
            // The router edge has already projected the exact ordered target
            // occurrences. The writer must consume its ExchangeSource directly;
            // applying the producer-relative ordinal binding again would insert
            // a second projection and sever the route-to-writer contract.
            route.sink.input = ConnectorWriteInputBinding::RootOutputByOrdinal;
            let handle = targets.take(ordinal).map_err(invalid_write)?;
            let writer = self.lower_table_writer(
                writer_source,
                receiver_distribution,
                route.sink,
                ordinal,
                auxiliary,
                handle,
            )?;
            writers.insert(ordinal, writer);
        }
        for (ordinal, mut group) in groups {
            let source = self.lower_position_shard_writer_source(ordinal, &group)?;
            group.writer.input = ConnectorWriteInputBinding::RootOutputByOrdinal;
            let handle = targets.take(ordinal).map_err(invalid_write)?;
            let writer = self.lower_table_writer(
                source,
                Distribution::Singleton,
                group.writer,
                ordinal,
                auxiliary,
                handle,
            )?;
            writers.insert(ordinal, writer);
        }
        self.current_fragment = source_fragment;
        let summary_edge = self.plan_builder.reserve_edge_id()?;
        use novarocks_physical_plan::SummaryField as CountField;
        let mut count_value = |field| {
            self.fragment_mut().add_value(
                ValueType::new(DataType::Int64, false),
                ValueOrigin::Summary { field },
            )
        };
        let summary = novarocks_physical_plan::SummaryOutput {
            edge: summary_edge,
            columns: novarocks_physical_plan::SummaryColumns::write_counts(
                count_value(CountField::Inserted)?,
                count_value(CountField::Replaced)?,
                count_value(CountField::Deleted)?,
            ),
            author: novarocks_physical_plan::SummaryAuthor::RouterSink,
        };
        let mut summaries = vec![summary];
        if let Some((fragment, verification)) = self.delete_verification {
            if fragment != source_fragment {
                return Err(invalid_write(
                    "deletion verification author must share the router fragment".into(),
                ));
            }
            summaries.push(verification);
        }
        self.fragment_mut()
            .set_summaries(summaries.into_boxed_slice());
        self.complete_fragment(
            source_fragment,
            router_root,
            FragmentSink::Router {
                effect,
                routes: router_routes.into_boxed_slice(),
            },
        )?;
        let (ordinals, writers): (Vec<_>, Vec<_>) = writers.into_iter().unzip();
        Ok(LoweredChangeStreamWriters {
            writers,
            target_ordinals: ordinals.into_boxed_slice(),
            summary: (source_fragment, summary),
        })
    }

    fn lower_single_writer_finish(
        self,
        writer: LoweredNode,
        ordinal: WriteTargetOrdinal,
        auxiliary: &WriterAuxiliaryPlan,
        count_mode: novarocks_physical_plan::FinishCountMode,
    ) -> Result<LoweredSqlPhysicalDraft, ContractLoweringError> {
        self.lower_writer_finish(
            vec![writer],
            Box::from([ordinal]),
            auxiliary,
            None,
            count_mode,
        )
    }

    fn lower_finish_summary_input(
        &mut self,
        source_fragment: FragmentId,
        summary: novarocks_physical_plan::SummaryOutput,
    ) -> Result<(NodeId, novarocks_physical_plan::SummaryColumns), ContractLoweringError> {
        use novarocks_physical_plan::{FragmentOutputPort, OutputRole, SummaryColumns};

        let exchange = self.fragment_mut().reserve_node_id()?;
        let mut imported = Vec::with_capacity(summary.columns.values().len());
        let mut mapping = Vec::with_capacity(imported.capacity());
        for (field, source_value) in summary.columns.fields() {
            let destination = self.fragment_mut().add_value(
                summary_value_type(field),
                ValueOrigin::ExchangeImport {
                    edge: summary.edge,
                    source_value,
                },
            )?;
            imported.push(destination);
            mapping.push((source_value, destination));
            self.work.step()?;
        }
        self.fragment_mut().add_exchange_source(
            exchange,
            summary.edge,
            mapping.clone().into_boxed_slice(),
            imported.clone().into_boxed_slice(),
            Distribution::Singleton,
            RowMultiplicity::SingleCopy,
        )?;
        let edge = Edge {
            merge_keys: None,
            id: summary.edge,
            role: OutputRole::Summary(summary.kind()),
            delivery: novarocks_physical_plan::DeliveryRequirement::MustDrain,
            kind: EdgeKind::Stream,
            source: EdgeSource {
                fragment: source_fragment,
                port: FragmentOutputPort::Summary(summary.kind()),
                projection: summary.columns.values().into(),
            },
            destination: EdgeDestination {
                fragment: self.current_fragment,
                node: exchange,
                receive_mapping: mapping.into_boxed_slice(),
            },
            partitioning: EdgePartitioning {
                source: Distribution::Singleton,
                destination: Distribution::Singleton,
                source_multiplicity: RowMultiplicity::SingleCopy,
                destination_multiplicity: RowMultiplicity::SingleCopy,
                routing_only: Box::default(),
            },
        };
        self.work.flush()?;
        self.record_edge(edge)?;
        self.work.step()?;
        let columns = match (summary.kind(), imported.as_slice()) {
            (novarocks_physical_plan::SummaryKind::WriteCounts, &[insert, replace, delete]) => {
                SummaryColumns::write_counts(insert, replace, delete)
            }
            (
                novarocks_physical_plan::SummaryKind::DeleteVerification,
                &[request, matched, insufficient, fingerprint],
            ) => SummaryColumns::delete_verification(request, matched, insufficient, fingerprint),
            _ => unreachable!("summary fields and kind share one declaration"),
        };
        Ok((exchange, columns))
    }

    fn lower_delete_verification_root(
        mut self,
        plan: &PhysicalPlanNode,
    ) -> Result<LoweredSqlPhysicalDraft, ContractLoweringError> {
        self.input_completion = novarocks_physical_plan::FragmentInputCompletion::MustDrain;
        let producer = self.allocate_fragment()?;
        self.current_fragment = producer;
        let author = self.lower_node(plan)?;
        let (source, summary) = self
            .delete_verification
            .take()
            .filter(|(source, _)| *source == producer)
            .ok_or_else(|| {
                invalid_write("delete verification root has no exact producer".into())
            })?;
        self.fragment_mut().set_summaries(Box::new([summary]));
        self.complete_fragment(producer, author.node, FragmentSink::Noop)?;
        self.current_fragment = ROOT_FRAGMENT_ID;
        let (exchange, columns) = self.lower_finish_summary_input(source, summary)?;
        let fields = columns
            .fields()
            .map(|(field, value)| ResultField {
                domain: novarocks_physical_plan::ResultValueDomain::Plain,
                name: field.name().into(),
                alias: None,
                value,
                ty: summary_value_type(field),
            })
            .collect::<Vec<_>>()
            .into_boxed_slice();
        self.complete_fragment(ROOT_FRAGMENT_ID, exchange, FragmentSink::Result)?;
        self.finish_draft(ResultPort {
            fragment: ROOT_FRAGMENT_ID,
            output: OutputPort {
                node: exchange,
                columns: columns.values().into(),
            },
            fields,
        })
    }

    fn lower_writer_finish(
        mut self,
        writers: Vec<LoweredNode>,
        ordinals: Box<[WriteTargetOrdinal]>,
        auxiliary: &WriterAuxiliaryPlan,
        summary: Option<(FragmentId, novarocks_physical_plan::SummaryOutput)>,
        count_mode: novarocks_physical_plan::FinishCountMode,
    ) -> Result<LoweredSqlPhysicalDraft, ContractLoweringError> {
        if matches!(
            count_mode,
            novarocks_physical_plan::FinishCountMode::LogicalChanges
        ) != summary.is_some()
        {
            return Err(invalid_write(
                "finish count mode and logical-summary input disagree".into(),
            ));
        }
        if writers.is_empty() || writers.len() != ordinals.len() {
            return Err(invalid_write(
                "writer finish has no exact writer set".into(),
            ));
        }
        let finish_fragment = self.allocate_fragment()?;
        self.current_fragment = finish_fragment;
        let mut exchange_nodes = Vec::with_capacity(writers.len());
        let mut exchange_outputs = Vec::with_capacity(writers.len());
        for writer in writers {
            let edge = self.plan_builder.reserve_edge_id()?;
            self.complete_fragment(writer.fragment, writer.node, FragmentSink::Stream { edge })?;
            let exchange = self.fragment_mut().reserve_node_id()?;
            let mut imports = Vec::with_capacity(writer.output.len());
            let mut imported = Vec::with_capacity(writer.output.len());
            for (ordinal, source) in writer.output.iter().enumerate() {
                let ty = writer_multiplex_value(auxiliary.schema(), ordinal, self.control)?;
                let destination = self.fragment_mut().add_value(
                    ty,
                    ValueOrigin::ExchangeImport {
                        edge,
                        source_value: *source,
                    },
                )?;
                imports.push((*source, destination));
                imported.push(destination);
            }
            self.fragment_mut().add_exchange_source(
                exchange,
                edge,
                imports.clone().into_boxed_slice(),
                imported.clone().into_boxed_slice(),
                Distribution::Singleton,
                RowMultiplicity::SingleCopy,
            )?;
            for (ordinal, (sent, received)) in imports.iter().enumerate() {
                let mut links = Vec::new();
                let present = self.record_state_link(
                    &mut links,
                    AggregateStateEndpoint {
                        fragment: writer.fragment,
                        node: writer.node,
                        value: *sent,
                    },
                    0,
                    ordinal,
                )?;
                if !present
                    && ordinal >= novarocks_connector_api::connector::write_stack::WRITE_RELATION_COLUMN_COUNT
                {
                    return Err(invalid_write(
                        "writer auxiliary stream has no original contribution fact".into(),
                    ));
                }
                if present {
                    let endpoint = self.state_endpoint(exchange, *received);
                    self.call_sources
                        .state_sources
                        .transport_observed(
                            endpoint,
                            AggregateStateTransport::Stream(edge),
                            links,
                            &mut self.work,
                        )
                        .map_err(Self::state_source_error)?;
                }
            }
            let edge_contract = Edge {
                merge_keys: None,
                id: edge,
                role: novarocks_physical_plan::OutputRole::WriterResults,
                delivery: novarocks_physical_plan::DeliveryRequirement::MustDrain,
                kind: EdgeKind::Stream,
                source: EdgeSource {
                    port: novarocks_physical_plan::FragmentOutputPort::Root,
                    fragment: writer.fragment,
                    projection: writer.output,
                },
                destination: EdgeDestination {
                    fragment: finish_fragment,
                    node: exchange,
                    receive_mapping: imports.into_boxed_slice(),
                },
                partitioning: EdgePartitioning {
                    source: Distribution::Singleton,
                    source_multiplicity: RowMultiplicity::SingleCopy,
                    destination: Distribution::Singleton,
                    destination_multiplicity: RowMultiplicity::SingleCopy,
                    routing_only: Box::default(),
                },
            };
            self.work.flush()?;
            self.record_edge(edge_contract)?;
            self.work.flush()?;

            self.work.step()?;
            exchange_nodes.push(exchange);
            exchange_outputs.push(imported.into_boxed_slice());
        }
        let (finish_input, imported) = if exchange_nodes.len() == 1 {
            (
                exchange_nodes[0],
                exchange_outputs.pop().unwrap().into_vec(),
            )
        } else {
            let union = self.fragment_mut().reserve_node_id()?;
            let mut output = Vec::with_capacity(auxiliary.schema().arrow_schema().fields().len());
            for (output_ordinal, _field) in auxiliary
                .schema()
                .arrow_schema()
                .fields()
                .iter()
                .enumerate()
            {
                let ty = writer_multiplex_value(auxiliary.schema(), output_ordinal, self.control)?;
                output.push(self.fragment_mut().add_value(
                    ty,
                    ValueOrigin::NodeOutput {
                        node: union,
                        output_ordinal: checked_ordinal("writer UnionAll output", output_ordinal)?,
                    },
                )?);
            }
            for (ordinal, value) in output.iter().enumerate() {
                let mut links = Vec::new();
                let mut complete = true;
                for (input_ordinal, (input, mapping)) in
                    exchange_nodes.iter().zip(&exchange_outputs).enumerate()
                {
                    complete &= self.record_state_link(
                        &mut links,
                        self.state_endpoint(*input, mapping[ordinal]),
                        input_ordinal,
                        ordinal,
                    )?;
                }
                if !complete
                    && ordinal >= novarocks_connector_api::connector::write_stack::WRITE_RELATION_COLUMN_COUNT
                {
                    return Err(invalid_write(
                        "writer auxiliary union lacks an original branch fact".into(),
                    ));
                }
                if complete {
                    let endpoint = self.state_endpoint(union, *value);
                    self.call_sources
                        .state_sources
                        .transport_observed(
                            endpoint,
                            AggregateStateTransport::UnionAll,
                            links,
                            &mut self.work,
                        )
                        .map_err(Self::state_source_error)?;
                }
            }
            self.fragment_mut().add_row_consuming(
                union,
                exchange_nodes.into_boxed_slice(),
                RequiredInputs::Singleton,
                Distribution::Singleton,
                output.clone().into_boxed_slice(),
                NodeKind::SetOp {
                    kind: SetOperationKind::UnionAll,
                    input_mappings: exchange_outputs.into_boxed_slice(),
                },
            )?;
            (union, output)
        };

        let finish = self.fragment_mut().reserve_node_id()?;
        let plan = auxiliary.final_plan();
        let root_schema = RootWriteResultSchema::new(plan.statistics_slots.len());
        let mut root_slots = root_schema.prefix_slot_ids().to_vec();
        root_slots.extend_from_slice(&plan.statistics_slots);
        let arrow_schema = root_schema.arrow_schema();
        let relation = self.writer_relation_schema(
            finish,
            root_schema.contract_version(),
            arrow_schema.fields(),
            &root_slots,
            None,
        )?;
        let LoweredWriterRelation {
            schema: output_schema,
            output,
            ..
        } = relation;
        if output_schema.revision != ROOT_WRITE_RESULT_SCHEMA_REVISION {
            return Err(invalid_write(
                "root write-result schema revision differs".into(),
            ));
        }
        let input_schema = writer_import_schema(auxiliary, &imported, self.control)?;
        let input_slots = auxiliary
            .schema()
            .slot_ids()
            .into_iter()
            .zip(imported.iter().copied())
            .collect::<BTreeMap<_, _>>();
        let mut final_values_by_slot = BTreeMap::new();
        let final_aggregates = auxiliary
            .final_plan()
            .calls()
            .iter()
            .enumerate()
            .map(|(call_ordinal, call)| {
                let input = input_slots
                    .get(&call.intermediate_input_slot_id())
                    .copied()
                    .ok_or_else(|| invalid_write("final aggregate input slot is unknown".into()))?;
                let output = self.fragment_mut().add_value(
                    writer_aggregate_result_type(call.resolved())?,
                    ValueOrigin::WriterDerived {
                        writer_node: finish,
                        kind: WriterDerivedKind::RelationAuxiliary,
                    },
                )?;
                if final_values_by_slot
                    .insert(call.final_output_slot_id(), output)
                    .is_some()
                {
                    return Err(invalid_write(
                        "final aggregate output slot is duplicated".into(),
                    ));
                }
                let phase = AggregatePhase::Final;
                let binding = lower_writer_aggregate_binding(call.resolved(), phase)?;
                let logical = self.capture_aggregate_source(&call.source)?;
                let site = novarocks_physical_plan::PhysicalCallSite::WriterFinal {
                    node: finish,
                    call: checked_ordinal("writer final call", call_ordinal)?,
                };
                self.record_aggregate_source(
                    site,
                    LoweredAggregateSourceEntry {
                        logical,
                        canonical: None,
                        phase,
                        runtime: AggregateRuntimeDemand::WriterState(input),
                        target: AggregateSourceTarget::Writer(output),
                    },
                )?;
                let endpoint = self.state_endpoint(finish_input, input);
                self.call_sources
                    .state_sources
                    .input_observed(self.current_fragment, site, endpoint, &mut self.work)
                    .map_err(Self::state_source_error)?;
                Ok(WriterAggregateCall {
                    input,
                    binding,
                    output,
                })
            })
            .collect::<Result<Vec<_>, ContractLoweringError>>()?;
        let mut statistics_targets = Vec::with_capacity(plan.statistics_targets().len());
        for target in plan.statistics_targets() {
            let mut final_outputs = Vec::with_capacity(target.final_output_slots.len());
            for slot in &target.final_output_slots {
                self.work.step()?;
                final_outputs.push(*final_values_by_slot.get(slot).ok_or_else(|| {
                    invalid_write("statistics target refers to an unknown final output".into())
                })?);
            }
            statistics_targets.push(WriterStatisticsTarget {
                write_target_ordinal: target.target,
                final_outputs: final_outputs.into_boxed_slice(),
            });
        }
        let mut finish_inputs = vec![finish_input];
        let mut summary_inputs = novarocks_physical_plan::PerKind {
            write_counts: None,
            delete_verification: None,
        };
        let mut summary_columns = novarocks_physical_plan::PerKind {
            write_counts: None,
            delete_verification: None,
        };
        for (source, summary) in summary.into_iter().chain(self.delete_verification) {
            let (exchange, columns) = self.lower_finish_summary_input(source, summary)?;
            let ordinal = checked_ordinal("TableFinish summary input", finish_inputs.len())?;
            finish_inputs.push(exchange);
            match summary.kind() {
                novarocks_physical_plan::SummaryKind::WriteCounts => {
                    summary_inputs.write_counts = Some(ordinal);
                    summary_columns.write_counts = Some(columns);
                }
                novarocks_physical_plan::SummaryKind::DeleteVerification => {
                    summary_inputs.delete_verification = Some(ordinal);
                    summary_columns.delete_verification = Some(columns);
                }
            }
        }
        self.fragment_mut().add_row_consuming(
            finish,
            finish_inputs.into_boxed_slice(),
            RequiredInputs::Singleton,
            Distribution::Singleton,
            output.clone(),
            NodeKind::TableFinish(WriterFinishSpec {
                count_mode,
                inputs: novarocks_physical_plan::FinishInputs {
                    writer_results: 0,
                    summaries: summary_inputs,
                },
                summaries: summary_columns,
                expected_target_ordinals: ordinals,
                input_schema,
                output_schema,
                final_aggregates: final_aggregates.into_boxed_slice(),
                statistics_targets: statistics_targets.into_boxed_slice(),
            }),
        )?;
        let fields = arrow_schema
            .fields()
            .iter()
            .zip(output.iter())
            .map(|(field, value)| ResultField {
                domain: novarocks_physical_plan::ResultValueDomain::Plain,
                name: field.name().clone().into_boxed_str(),
                alias: None,
                value: *value,
                ty: ValueType::new(field.data_type().clone(), field.is_nullable()),
            })
            .collect::<Vec<_>>()
            .into_boxed_slice();
        self.complete_fragment(finish_fragment, finish, FragmentSink::Result)?;
        self.finish_draft(ResultPort {
            fragment: finish_fragment,
            output: OutputPort {
                node: finish,
                columns: output,
            },
            fields,
        })
    }

    fn lower_redistribute(
        &mut self,
        plan: &PhysicalPlanNode,
        redistribute: &crate::planner::physical::RedistributeNode,
        shared_hash_scheme: Option<HashPartitionScheme>,
    ) -> Result<LoweredNode, ContractLoweringError> {
        let child = redistribute_input(plan, redistribute)?;
        if let PhysicalPlanKind::CTEConsume(consume) = &child.kind {
            let layout = self.redistribute_layout(redistribute, shared_hash_scheme)?;
            return self.lower_fused_cte_consume(child, consume, layout);
        }
        let source = self.lower_exchange_source(child, "Redistribute")?;
        let layout = self.redistribute_layout(redistribute, shared_hash_scheme)?;
        self.append_exchange(source, &plan.output_columns, layout)
    }

    fn lower_fused_cte_consume(
        &mut self,
        plan: &PhysicalPlanNode,
        consume: &crate::planner::payload::PlanCTEConsumeNode,
        layout: ExchangeLayout,
    ) -> Result<LoweredNode, ContractLoweringError> {
        // The CTE import is the receiver of the original redistribution.
        // It keeps the child's probes and display names when the hop is fused.
        // The caller annotates it as that redistribution, whose estimate
        // describes the transfer this node receives.
        self.work.step()?;
        let lowered = self.lower_cte_consume(plan, consume, layout)?;
        self.record_runtime_filter_probes(plan, &lowered)?;
        self.annotate_output_display_names(&lowered);
        Ok(lowered)
    }

    fn lower_exchange_source(
        &mut self,
        plan: &PhysicalPlanNode,
        owner: &'static str,
    ) -> Result<LoweredNode, ContractLoweringError> {
        let destination = self.current_fragment;
        let source_fragment = self.allocate_fragment()?;
        self.current_fragment = source_fragment;
        let lowered = self.lower_node(plan);
        self.current_fragment = destination;
        let source = lowered?;
        // A nested global row request can finish the first fragment with
        // its own sender and continue on its singleton receiver.
        if source.fragment != source_fragment && !self.completions.contains_key(&source_fragment) {
            return Err(ContractLoweringError::UnexpectedFragment {
                node: owner,
                expected: source_fragment,
                actual: source.fragment,
            });
        }
        Ok(source)
    }

    fn redistribute_layout(
        &mut self,
        redistribute: &crate::planner::physical::RedistributeNode,
        shared_hash_scheme: Option<HashPartitionScheme>,
    ) -> Result<ExchangeLayout, ContractLoweringError> {
        Ok(match &redistribute.mode {
            RedistributeMode::Gather => {
                require_no_partition_expressions("Gather", &redistribute.partition_exprs)?;
                ExchangeLayout::Gather
            }
            RedistributeMode::Broadcast => {
                require_no_partition_expressions("Broadcast", &redistribute.partition_exprs)?;
                ExchangeLayout::Broadcast
            }
            RedistributeMode::Hash { cols, source } => {
                if cols.is_empty() {
                    return Err(ContractLoweringError::EmptyPartitionKeys {
                        node: "Redistribute",
                    });
                }
                if redistribute.partition_exprs.len() != cols.len()
                    || redistribute
                        .partition_exprs
                        .iter()
                        .zip(cols)
                        .any(|(expression, column)| {
                            identity_column_ref(expression) != Some(*column)
                        })
                {
                    return Err(ContractLoweringError::InvalidPartitionExpressions {
                        node: "Redistribute",
                        detail: "hash partition expressions are not the exact ordered key columns",
                    });
                }
                let algorithm = source.exchange_algorithm();
                let scheme = match shared_hash_scheme {
                    Some(scheme) if algorithm == scheme.definition.algorithm => scheme,
                    Some(_) => {
                        return Err(ContractLoweringError::InvalidPartitionExpressions {
                            node: "Redistribute",
                            detail: "shared partition space uses an incompatible hash identity",
                        });
                    }
                    None => self.allocate_exchange_hash_scheme(algorithm)?,
                };
                ExchangeLayout::Hash {
                    keys: cols.clone().into_boxed_slice(),
                    scheme,
                }
            }
        })
    }

    fn append_exchange(
        &mut self,
        source: LoweredNode,
        output_columns: &[OutputColumn],
        layout: ExchangeLayout,
    ) -> Result<LoweredNode, ContractLoweringError> {
        if source.properties.row_multiplicity != RowMultiplicity::SingleCopy {
            return Err(ContractLoweringError::PropertyRequirementUnsatisfied {
                node: "Redistribute",
                detail: "exchange source is not single-copy",
            });
        }
        if output_columns.len() != source.output.len() {
            return Err(ContractLoweringError::ArityMismatch {
                context: "exchange output",
                expected: source.output.len(),
                actual: output_columns.len(),
            });
        }
        let destination = self.current_fragment;
        if destination == source.fragment {
            return Err(ContractLoweringError::UnexpectedFragment {
                node: "ExchangeSource",
                expected: destination,
                actual: source.fragment,
            });
        }
        let edge = self.plan_builder.reserve_edge_id()?;
        let receiver = self.fragment_mut().reserve_node_id()?;
        let mut imported_by_source = BTreeMap::new();
        let mut receive_mapping = Vec::with_capacity(source.output.len());
        let mut output = Vec::with_capacity(source.output.len());
        let mut columns = BTreeMap::new();
        for (ordinal, (source_value, column)) in
            source.output.iter().zip(output_columns).enumerate()
        {
            let imported = match imported_by_source.get(source_value).copied() {
                Some(imported) => imported,
                None => {
                    // An edge carries the column as it stands on the other
                    // side: what arrives is what was sent, so the import
                    // admits what the source value admits even where the
                    // statement was analyzed to expect less.
                    let sent = self.value_declared_type_in(source.fragment, *source_value)?;
                    let ty = self.projected_value_type(value_type(column), sent)?;
                    let imported = self.fragment_mut().add_value(
                        ty,
                        ValueOrigin::ExchangeImport {
                            edge,
                            source_value: *source_value,
                        },
                    )?;
                    imported_by_source.insert(*source_value, imported);
                    imported
                }
            };
            if let Some(previous) = columns.insert(column.column_id, imported)
                && previous != imported
            {
                return Err(ContractLoweringError::OutputColumnMismatch {
                    node: "ExchangeSource",
                    ordinal,
                    detail: "one SQL column identity maps to different imported values".into(),
                });
            }
            receive_mapping.push((*source_value, imported));
            output.push(imported);
        }

        let merge_keys = if matches!(layout, ExchangeLayout::OrderedGather) {
            let mut destination = Vec::with_capacity(source.properties.ordering.len());
            for key in &source.properties.ordering {
                self.work.step()?;
                let value = imported_by_source.get(&key.value).copied().ok_or(
                    ContractLoweringError::UnsupportedTopNShape {
                        detail: "ordered exchange key is absent from the sender output",
                    },
                )?;
                destination.push(OrderingKey { value, ..*key });
            }
            Some(novarocks_physical_plan::MergeKeys {
                source: source.properties.ordering.clone(),
                destination: destination.into_boxed_slice(),
            })
        } else {
            None
        };
        let partitioning = exchange_partitioning(layout, &source.columns, &columns)?;
        self.fragment_mut().add_exchange_source_with_ordering(
            receiver,
            edge,
            receive_mapping.clone().into_boxed_slice(),
            output.clone().into_boxed_slice(),
            partitioning.destination.clone(),
            partitioning.destination_multiplicity,
            merge_keys
                .as_ref()
                .map(|keys| keys.destination.clone())
                .unwrap_or_default(),
        )?;
        let properties = self
            .fragment_mut()
            .node_output_properties(receiver)
            .expect("the exchange source was just inserted")
            .clone();
        let mut state_imports: BTreeMap<ValueId, Vec<AggregateStateLink>> = BTreeMap::new();
        for (ordinal, (sent, imported)) in receive_mapping.iter().enumerate() {
            let source_endpoint = AggregateStateEndpoint {
                fragment: source.fragment,
                node: source.node,
                value: *sent,
            };
            if !self
                .call_sources
                .state_sources
                .contains_observed(source_endpoint, &mut self.work)
                .map_err(Self::state_source_error)?
            {
                continue;
            }
            self.work.flush()?;
            let links = state_imports.entry(*imported).or_default();
            self.work.step()?;
            self.record_state_link(
                links,
                AggregateStateEndpoint {
                    fragment: source.fragment,
                    node: source.node,
                    value: *sent,
                },
                0,
                ordinal,
            )?;
        }
        for (value, links) in state_imports {
            let endpoint = self.state_endpoint(receiver, value);
            self.call_sources
                .state_sources
                .transport_observed(
                    endpoint,
                    AggregateStateTransport::Stream(edge),
                    links,
                    &mut self.work,
                )
                .map_err(Self::state_source_error)?;
        }
        let edge_contract = Edge {
            merge_keys,
            role: novarocks_physical_plan::OutputRole::Relational,
            delivery: self.relational_delivery(),
            id: edge,
            kind: EdgeKind::Stream,
            source: EdgeSource {
                port: novarocks_physical_plan::FragmentOutputPort::Root,
                fragment: source.fragment,
                projection: source.output.clone(),
            },
            destination: EdgeDestination {
                fragment: destination,
                node: receiver,
                receive_mapping: receive_mapping.into_boxed_slice(),
            },
            partitioning,
        };
        self.record_edge(edge_contract)?;

        self.complete_fragment(source.fragment, source.node, FragmentSink::Stream { edge })?;
        let lowered = LoweredNode {
            fragment: destination,
            node: receiver,
            output: output.into_boxed_slice(),
            columns,
            properties,
            // A column keeps its name across the edge: what arrives is
            // what was sent, and the sender already said what it calls it.
            display_names: source
                .output
                .iter()
                .zip(source.display_names.iter())
                .map(|(value, fallback)| {
                    self.annotated_values
                        .get(&(source.fragment, *value))
                        .cloned()
                        .unwrap_or_else(|| fallback.clone())
                })
                .collect::<Vec<_>>()
                .into_boxed_slice(),
        };
        // Shared-scheme joins lower Redistribute directly, so they do not
        // pass through lower_node's annotation step. Publish every receiver
        // value now, including keys hidden by SEMI/ANTI or null extension.
        self.annotate_output_display_names(&lowered);
        Ok(lowered)
    }

    fn ensure_singleton(
        &mut self,
        child: LoweredNode,
        output_columns: &[OutputColumn],
    ) -> Result<LoweredNode, ContractLoweringError> {
        if child.properties.distribution == Distribution::Singleton
            && child.properties.row_multiplicity == RowMultiplicity::SingleCopy
        {
            return Ok(child);
        }
        let destination = self.allocate_fragment()?;
        self.current_fragment = destination;
        self.append_exchange(child, output_columns, ExchangeLayout::Gather)
    }

    fn lower_hash_join(
        &mut self,
        plan: &PhysicalPlanNode,
        join: &crate::planner::physical::PhysicalHashJoinNode,
    ) -> Result<LoweredNode, ContractLoweringError> {
        expect_children(plan, 2)?;
        require_output_shape("HashJoin", &plan.output_columns, &join.output_columns)?;
        if join.condition.keys().is_empty() {
            return Err(ContractLoweringError::InvalidJoin {
                node: "HashJoin",
                detail: "hash join has no equality keys",
            });
        }
        let kind = join.join_type.physical();
        if kind != ContractJoinKind::LeftMark
            && (kind == ContractJoinKind::NullAwareLeftAnti) != join.condition.is_null_aware()
        {
            return Err(ContractLoweringError::InvalidJoin {
                node: "HashJoin",
                detail: "hash join kind and condition variant disagree",
            });
        }
        if kind == ContractJoinKind::Cross {
            return Err(ContractLoweringError::InvalidJoin {
                node: "HashJoin",
                detail: "cross join cannot use hash-join lowering",
            });
        }
        let build_side = join.build_side.physical();
        let distribution = resolve_hash_join_distribution(join)?;

        // A partitioned join's two inputs stand in one partition space. An
        // input that already stands in one names it -- two subqueries
        // aggregated on the key they are joined by arrive that way -- and the
        // side still to be shuffled is sent into that same space. Only when
        // neither side arrives partitioned does the join open a space of its
        // own.
        let join_hash = if join.condition.partition_keys().iter().any(|condition| {
            novarocks_scalar_types::contains_variant(condition.left.value_type.value_type())
        }) {
            PartitionHashAlgorithm::VariantV1
        } else {
            PartitionHashAlgorithm::ExchangeV1
        };
        let mut lowered_children: [Option<LoweredNode>; 2] = [None, None];
        let mut shared_hash_scheme = None;
        if distribution == ContractJoinDistribution::Partitioned {
            for (ordinal, child) in plan.children.iter().enumerate() {
                if matches!(
                    &child.kind,
                    PhysicalPlanKind::Redistribute(redistribute)
                        if matches!(redistribute.mode, RedistributeMode::Hash { .. })
                ) {
                    continue;
                }
                let lowered = self.lower_node(child)?;
                if let Distribution::Hash { scheme, .. } = &lowered.properties.distribution {
                    if scheme.definition.algorithm != join_hash {
                        return Err(ContractLoweringError::InvalidJoin {
                            node: "HashJoin",
                            detail: "hash join input uses a different partition identity",
                        });
                    }
                    if shared_hash_scheme
                        .as_ref()
                        .is_some_and(|expected| expected != scheme)
                    {
                        return Err(ContractLoweringError::InvalidJoin {
                            node: "HashJoin",
                            detail: "partitioned inputs arrive in different hash partition spaces",
                        });
                    }
                    shared_hash_scheme = Some(scheme.clone());
                }
                lowered_children[ordinal] = Some(lowered);
            }
            if shared_hash_scheme.is_none() {
                shared_hash_scheme = Some(self.allocate_exchange_hash_scheme(join_hash)?);
            }
        }
        let mut inputs = Vec::with_capacity(2);
        for (ordinal, child) in plan.children.iter().enumerate() {
            let lowered = match lowered_children[ordinal].take() {
                Some(lowered) => lowered,
                None => match (&child.kind, &shared_hash_scheme) {
                    (PhysicalPlanKind::Redistribute(redistribute), Some(scheme))
                        if matches!(redistribute.mode, RedistributeMode::Hash { .. }) =>
                    {
                        self.begin_lower_node(child)?;
                        let input =
                            self.lower_redistribute(child, redistribute, Some(scheme.clone()))?;
                        self.finish_lower_node(child, &input)?;
                        input
                    }
                    _ => self.lower_node(child)?,
                },
            };
            if lowered.fragment != self.current_fragment {
                return Err(ContractLoweringError::UnexpectedFragment {
                    node: "HashJoin",
                    expected: self.current_fragment,
                    actual: lowered.fragment,
                });
            }
            inputs.push(lowered);
        }
        let [left, right] = inputs.as_slice() else {
            unreachable!("hash join arity is checked before lowering children")
        };

        let node = self.fragment_mut().reserve_node_id()?;
        if let Some(scope) = &mut self.required_repair
            && scope.visit_join(plan, (self.current_fragment, node))?
        {
            let placement = novarocks_physical_plan::StagePlacementPolicy::Singleton;
            if self
                .write_stage_placements
                .get(&self.current_fragment)
                .is_some_and(|previous| previous != &placement)
            {
                return Err(invalid_write(
                    "Required scope producer has a conflicting placement".into(),
                ));
            }
            self.write_stage_placements
                .insert(self.current_fragment, placement);
        }
        let mut keys = Vec::with_capacity(join.condition.keys().len());
        let scope_conditions = join.condition.scope_keys().map_or(&[][..], Vec::as_slice);
        let mut scope_keys = Vec::with_capacity(scope_conditions.len());
        let mut left_key_values = Vec::with_capacity(join.condition.partition_keys().len());
        let mut right_key_values = Vec::with_capacity(join.condition.partition_keys().len());
        for (ordinal, condition) in join
            .condition
            .keys()
            .iter()
            .chain(scope_conditions)
            .enumerate()
        {
            // Both sides are read in the plan's own vocabulary, where a
            // list's element is `item` and a map's entries are `entries`/
            // `key`/`value`. One side coming from a connector and the other
            // from a projection would otherwise differ over decoration
            // neither of them compares by.
            let left_key_type = expression_type(&condition.left);
            let right_key_type = expression_type(&condition.right);
            if [&left_key_type, &right_key_type]
                .into_iter()
                .any(|key| key.value_type().contains_json_leaf())
            {
                return Err(ContractLoweringError::InvalidJoin {
                    node: "HashJoin",
                    detail: "JSON hash matching requires prepared keys",
                });
            }
            // The values the exchange partitioned by are the ones below any
            // conversion: the partition hash already widens every narrow
            // integer to the same eight bytes, so a side converted here still
            // meets the other where it was sent.
            let left_value = direct_join_key_value(&condition.left, left);
            let right_value = direct_join_key_value(&condition.right, right);
            let left_expr = self.lower_expression(node, &condition.left, &left.columns)?;
            let right_expr = self.lower_expression(node, &condition.right, &right.columns)?;
            let value_key = ordinal < join.condition.keys().len();
            let member = value_key && join.condition.is_null_aware();
            let (left_expr, right_expr) = if member {
                // The binder has already cast and unwrapped both operands.
                // Re-inferring this type here would lose nested type metadata.
                (left_expr, right_expr)
            } else if condition.match_relation
                == novarocks_scalar_types::JoinKeyMatch::JsonCanonical
            {
                if left_value.is_none()
                    || right_value.is_none()
                    || [&left_key_type, &right_key_type].into_iter().any(|ty| {
                        !condition
                            .match_relation
                            .supports_typed(ty, condition.null_safe)
                    })
                {
                    return Err(ContractLoweringError::InvalidJoin {
                        node: "HashJoin",
                        detail: "JSON matching requires two exact projected key positions",
                    });
                }
                // These positions already have the exact common key carrier.
                // Their independent NULL declarations belong to their inputs.
                (left_expr, right_expr)
            } else if matches!(
                left_key_type.value_type().kind(),
                novarocks_scalar_types::ValueKind::BoundedCharacter(ty)
                    if ty.kind() == novarocks_scalar_types::CharacterKind::Char
            ) && left_key_type.value_type().kind() == right_key_type.value_type().kind()
                && left_key_type.data_type() == right_key_type.data_type()
            {
                // Equal-width CHAR inputs already use the same compact keys
                // that were hashed at exchange. Inferring a type from UTF-8
                // alone would insert casts to VARCHAR and lose that identity.
                (left_expr, right_expr)
            } else {
                let compared =
                    self.common_comparison_value_type(&left_key_type, &right_key_type)?;
                (
                    self.cast_expression_to(node, left_expr, &compared)?,
                    self.cast_expression_to(node, right_expr, &compared)?,
                )
            };
            let left_root =
                self.root_definition(node, left_expr, EvaluationDemand::Value, RootScope::Port(0))?;
            let right_root = self.root_definition(
                node,
                right_expr,
                EvaluationDemand::Value,
                RootScope::Port(1),
            )?;
            let key = JoinKey {
                left: left_root,
                right: right_root,
                null_safe: condition.null_safe,
                match_relation: condition.match_relation,
            };
            if !member {
                left_key_values.push(left_value);
                right_key_values.push(right_value);
            }
            if value_key {
                keys.push(key);
            } else {
                scope_keys.push(key);
            }
        }

        let required_inputs = hash_join_required_inputs(HashJoinRequirement {
            kind,
            build_side,
            distribution,
            left,
            right,
            left_keys: &left_key_values,
            right_keys: &right_key_values,
        })?;
        let visible = merge_visible_columns("HashJoin", &left.columns, &right.columns)?;
        let residual = join
            .condition
            .residual()
            .as_ref()
            .map(|predicate| {
                if *predicate.value_type.data_type() != DataType::Boolean {
                    return Err(ContractLoweringError::JoinPredicateIsNotBoolean {
                        node: "HashJoin",
                        actual: predicate.value_type.data_type().clone(),
                    });
                }
                let definition = self.lower_expression(node, predicate, &visible)?;
                self.root_definition(
                    node,
                    definition,
                    EvaluationDemand::TruthOnly,
                    RootScope::AllPorts,
                )
            })
            .transpose()?;
        let lowered_output = self.lower_join_outputs(
            node,
            JoinOutputRequest {
                mark_column: match join.join_type {
                    crate::common::JoinKind::LeftMark { mark, .. } => Some(mark),
                    _ => None,
                },
                kind,
                requested: &plan.output_columns,
                left,
                left_columns: &plan.children[0].output_columns,
                right,
                right_columns: &plan.children[1].output_columns,
            },
        )?;
        let JoinOutput {
            output,
            columns,
            null_extended,
        } = lowered_output;
        let output_distribution = if distribution == ContractJoinDistribution::Singleton {
            Distribution::Singleton
        } else {
            hash_join_output_distribution(kind, build_side, left, right)
        };
        let output_distribution = bind_join_distribution(
            join,
            output_distribution,
            &output,
            &columns,
            &left_key_values,
            &right_key_values,
        )?;
        self.fragment_mut().add_join(
            node,
            [left.node, right.node],
            required_inputs,
            output.clone(),
            output_distribution,
            NodeKind::HashJoin {
                kind,
                condition: match &join.condition {
                    novarocks_physical_plan::HashJoinCondition::Ordinary { .. } => {
                        novarocks_physical_plan::HashJoinCondition::Ordinary {
                            keys: keys.into_boxed_slice(),
                            residual,
                        }
                    }
                    novarocks_physical_plan::HashJoinCondition::NullAwareEqual {
                        member_relation,
                        ..
                    } => novarocks_physical_plan::HashJoinCondition::NullAwareEqual {
                        member_relation: *member_relation,
                        value_equal_keys: keys.into_boxed_slice(),
                        scope_keys: scope_keys.into_boxed_slice(),
                        eligibility: residual,
                    },
                },
                build_side,
                distribution,
                null_extended,
            },
        )?;
        let properties = self
            .fragment_mut()
            .node_output_properties(node)
            .expect("the join was just inserted")
            .clone();
        for intent in &join.build_runtime_filters {
            if self.unstatable_runtime_filters.contains(&intent.filter_id) {
                continue;
            }
            let key_ordinal = u32::try_from(intent.expr_order).map_err(|_| {
                ContractLoweringError::InvalidRuntimeFilter {
                    id: intent.filter_id,
                    detail: "join equality ordinal exceeds u32".to_string(),
                }
            })?;
            let (build_value, probe_value) = match build_side {
                ContractJoinSide::Left => (
                    left_key_values.get(intent.expr_order).copied().flatten(),
                    right_key_values.get(intent.expr_order).copied().flatten(),
                ),
                ContractJoinSide::Right => (
                    right_key_values.get(intent.expr_order).copied().flatten(),
                    left_key_values.get(intent.expr_order).copied().flatten(),
                ),
            };
            let (Some(build_value), Some(probe_value)) = (build_value, probe_value) else {
                return Err(ContractLoweringError::InvalidRuntimeFilter {
                    id: intent.filter_id,
                    detail: "join runtime filter key is not one direct lowered ValueId".to_string(),
                });
            };
            let (expected_build_expr, expected_probe_expr) = match build_side {
                ContractJoinSide::Left => (
                    &join.condition.keys()[intent.expr_order].left,
                    &join.condition.keys()[intent.expr_order].right,
                ),
                ContractJoinSide::Right => (
                    &join.condition.keys()[intent.expr_order].right,
                    &join.condition.keys()[intent.expr_order].left,
                ),
            };
            let probe_column = identity_column_ref(expected_probe_expr).ok_or_else(|| {
                ContractLoweringError::InvalidRuntimeFilter {
                    id: intent.filter_id,
                    detail: "join probe key is not a direct column".to_string(),
                }
            })?;
            if identity_column_ref(&intent.build_expr) != identity_column_ref(expected_build_expr)
                || identity_column_ref(&intent.probe_expr) != Some(probe_column)
            {
                return Err(ContractLoweringError::InvalidRuntimeFilter {
                    id: intent.filter_id,
                    detail: "producer intent differs from the exact frozen join key".to_string(),
                });
            }
            let pending = PendingRuntimeFilterBuild::Join {
                fragment: self.current_fragment,
                node,
                key_ordinal,
                build_side,
                build_value,
                probe_column,
                probe_value,
                null_semantics: match intent.null_semantics {
                    crate::planner::runtime_filter::contract::NullSemantics::NeverMatches => {
                        RuntimeFilterNullSemantics::NeverMatches
                    }
                    crate::planner::runtime_filter::contract::NullSemantics::NullSafeEqual => {
                        RuntimeFilterNullSemantics::NullSafeEqual
                    }
                },
            };
            if self
                .runtime_filter_builds
                .insert(intent.filter_id, pending)
                .is_some()
            {
                return Err(ContractLoweringError::InvalidRuntimeFilter {
                    id: intent.filter_id,
                    detail: "more than one producer owns the filter".to_string(),
                });
            }
        }
        Ok(LoweredNode {
            fragment: self.current_fragment,
            node,
            output,
            columns,
            properties,
            display_names: plan
                .output_columns
                .iter()
                .map(|column| column.name.clone())
                .collect::<Vec<_>>()
                .into_boxed_slice(),
        })
    }

    fn lower_nest_loop_join(
        &mut self,
        plan: &PhysicalPlanNode,
        join: &crate::planner::physical::PhysicalNestLoopJoinNode,
    ) -> Result<LoweredNode, ContractLoweringError> {
        expect_children(plan, 2)?;
        require_output_shape("NestLoopJoin", &plan.output_columns, &join.output_columns)?;
        let left = self.lower_node(&plan.children[0])?;
        let right = self.lower_node(&plan.children[1])?;
        require_same_fragment("NestLoopJoin", &left, &right)?;
        let (distribution, required_inputs, output_distribution) = if left.properties.distribution
            == Distribution::Singleton
            && right.properties.distribution == Distribution::Singleton
            && left.properties.row_multiplicity == RowMultiplicity::SingleCopy
            && right.properties.row_multiplicity == RowMultiplicity::SingleCopy
        {
            (
                NestLoopJoinDistribution::Singleton,
                Box::from([singleton_requirement(), singleton_requirement()]),
                Distribution::Singleton,
            )
        } else if right.properties.distribution == Distribution::Broadcast
            && right.properties.row_multiplicity == RowMultiplicity::Replicated
            && left.properties.row_multiplicity == RowMultiplicity::SingleCopy
        {
            (
                NestLoopJoinDistribution::BroadcastRight,
                Box::from([
                    PhysicalProperties {
                        local: novarocks_physical_plan::LocalLayout::Unknown,
                        distribution: left.properties.distribution.clone(),
                        row_multiplicity: RowMultiplicity::SingleCopy,
                        ordering: Box::default(),
                    },
                    PhysicalProperties {
                        local: novarocks_physical_plan::LocalLayout::Unknown,
                        distribution: Distribution::Broadcast,
                        row_multiplicity: RowMultiplicity::Replicated,
                        ordering: Box::default(),
                    },
                ]),
                left.properties.distribution.clone(),
            )
        } else {
            return Err(ContractLoweringError::PropertyRequirementUnsatisfied {
                node: "NestLoopJoin",
                detail: "children prove neither singleton/singleton nor single-copy-left/broadcast-right placement",
            });
        };
        let kind = join.join_type.physical();
        if distribution == NestLoopJoinDistribution::BroadcastRight
            && !matches!(
                kind,
                ContractJoinKind::Cross
                    | ContractJoinKind::Inner
                    | ContractJoinKind::LeftOuter
                    | ContractJoinKind::LeftSemi
                    | ContractJoinKind::LeftAnti
                    | ContractJoinKind::NullAwareLeftAnti
            )
        {
            return Err(ContractLoweringError::InvalidJoin {
                node: "NestLoopJoin",
                detail: "right-broadcast placement is unsafe for this join kind",
            });
        }
        if kind == ContractJoinKind::Cross && join.condition.is_some() {
            return Err(ContractLoweringError::InvalidJoin {
                node: "NestLoopJoin",
                detail: "cross join carries a predicate",
            });
        }
        let node = self.fragment_mut().reserve_node_id()?;
        let visible = merge_visible_columns("NestLoopJoin", &left.columns, &right.columns)?;
        let member = if let Some(member) = &join.member {
            let probe = self.lower_expression(node, &member.probe, &left.columns)?;
            let build = self.lower_expression(node, &member.build, &right.columns)?;
            Some(novarocks_physical_plan::NestLoopMember {
                probe: self.root_definition(
                    node,
                    probe,
                    EvaluationDemand::Value,
                    RootScope::Port(0),
                )?,
                build: self.root_definition(
                    node,
                    build,
                    EvaluationDemand::Value,
                    RootScope::Port(1),
                )?,
                member_relation: member.member_relation,
            })
        } else {
            None
        };
        let predicate = join
            .condition
            .as_ref()
            .map(|predicate| {
                if *predicate.value_type.data_type() != DataType::Boolean {
                    return Err(ContractLoweringError::JoinPredicateIsNotBoolean {
                        node: "NestLoopJoin",
                        actual: predicate.value_type.data_type().clone(),
                    });
                }
                let definition = self.lower_expression(node, predicate, &visible)?;
                self.root_definition(
                    node,
                    definition,
                    EvaluationDemand::TruthOnly,
                    RootScope::AllPorts,
                )
            })
            .transpose()?;
        let JoinOutput {
            output,
            columns,
            null_extended,
        } = self.lower_join_outputs(
            node,
            JoinOutputRequest {
                mark_column: join.join_type.mark_output().map(|column| column.column_id),
                kind,
                requested: &plan.output_columns,
                left: &left,
                left_columns: &plan.children[0].output_columns,
                right: &right,
                right_columns: &plan.children[1].output_columns,
            },
        )?;
        self.fragment_mut().add_join(
            node,
            [left.node, right.node],
            required_inputs,
            output.clone(),
            output_distribution,
            NodeKind::NestLoopJoin {
                kind,
                distribution,
                member,
                predicate,
                null_extended,
            },
        )?;
        let properties = self
            .fragment_mut()
            .node_output_properties(node)
            .expect("the join was just inserted")
            .clone();
        Ok(LoweredNode {
            fragment: self.current_fragment,
            node,
            output,
            columns,
            properties,
            display_names: plan
                .output_columns
                .iter()
                .map(|column| column.name.clone())
                .collect::<Vec<_>>()
                .into_boxed_slice(),
        })
    }

    fn lower_join_outputs(
        &mut self,
        node: NodeId,
        request: JoinOutputRequest<'_>,
    ) -> Result<JoinOutput, ContractLoweringError> {
        let null_sides = match request.kind {
            ContractJoinKind::LeftOuter => (false, true),
            ContractJoinKind::RightOuter => (true, false),
            ContractJoinKind::FullOuter => (true, true),
            _ => (false, false),
        };
        let mut extensions = BTreeMap::new();
        let mut output = Vec::with_capacity(request.requested.len());
        let mut columns = BTreeMap::new();
        let mut null_extended = Vec::new();
        for (ordinal, column) in request.requested.iter().enumerate() {
            if request.kind == ContractJoinKind::LeftMark
                && request.mark_column == Some(column.column_id)
            {
                let value = self
                    .fragment_mut()
                    .add_value(value_type(column), ValueOrigin::JoinMark { node })?;
                columns.insert(column.column_id, value);
                output.push(value);
                continue;
            }
            let matches = [
                request
                    .left
                    .columns
                    .get(&column.column_id)
                    .copied()
                    .map(|value| (0, value)),
                request
                    .right
                    .columns
                    .get(&column.column_id)
                    .copied()
                    .map(|value| (1, value)),
            ]
            .into_iter()
            .flatten()
            .collect::<Vec<_>>();
            let [(side, source)] = matches.as_slice() else {
                return Err(ContractLoweringError::OutputColumnMismatch {
                    node: "Join",
                    ordinal,
                    detail: "column is absent from both inputs or ambiguous across inputs".into(),
                });
            };
            let source_column = if *side == 0 {
                find_output_column(request.left_columns, column.column_id)
            } else {
                find_output_column(request.right_columns, column.column_id)
            };
            let source_ty = source_column.map(value_type).ok_or(
                ContractLoweringError::OutputColumnMismatch {
                    node: "Join",
                    ordinal,
                    detail: "input column type is unavailable".into(),
                },
            )?;
            // Both sides are read in the plan's own vocabulary, where a list's
            // element is `item` and a map's entries are `entries`/`key`/
            // `value`. Reading one of them raw would make a nested column
            // differ from itself.
            if source_ty.data_type() != value_type(column).data_type() {
                return Err(ContractLoweringError::OutputColumnMismatch {
                    node: "Join",
                    ordinal,
                    detail: format!(
                        "output {:?} differs from its input value {:?}",
                        value_type(column).data_type(),
                        source_ty.data_type()
                    ),
                });
            }
            let nullable_side = if *side == 0 {
                null_sides.0
            } else {
                null_sides.1
            };
            let value = if nullable_side {
                if !column.value_type.nullable() {
                    return Err(ContractLoweringError::OutputColumnMismatch {
                        node: "Join",
                        ordinal,
                        detail: "NULL-extended side publishes a non-nullable output".into(),
                    });
                }
                match extensions.get(source).copied() {
                    Some(value) => value,
                    None => {
                        let value = self.fragment_mut().add_value(
                            value_type(column),
                            ValueOrigin::NullExtended { node, of: *source },
                        )?;
                        extensions.insert(*source, value);
                        null_extended.push(value);
                        value
                    }
                }
            } else if source_ty.nullable() == column.value_type.nullable() {
                *source
            } else {
                return Err(ContractLoweringError::OutputColumnMismatch {
                    node: "Join",
                    ordinal,
                    detail: "output nullability is not justified by the join kind".into(),
                });
            };
            if let Some(previous) = columns.insert(column.column_id, value)
                && previous != value
            {
                return Err(ContractLoweringError::OutputColumnMismatch {
                    node: "Join",
                    ordinal,
                    detail: "one SQL column identity maps to different output values".into(),
                });
            }
            output.push(value);
        }
        Ok(JoinOutput {
            output: output.into_boxed_slice(),
            columns,
            null_extended: null_extended.into_boxed_slice(),
        })
    }

    fn lower_set_op(
        &mut self,
        plan: &PhysicalPlanNode,
        set_op: &crate::planner::physical::PhysicalSetOpNode,
    ) -> Result<LoweredNode, ContractLoweringError> {
        if plan.children.len() < 2 {
            return Err(ContractLoweringError::ArityMismatch {
                context: "SetOp inputs",
                expected: 2,
                actual: plan.children.len(),
            });
        }
        require_output_shape("SetOp", &plan.output_columns, &set_op.output_columns)?;
        if set_op.child_output_columns.len() != plan.children.len() {
            return Err(ContractLoweringError::ArityMismatch {
                context: "SetOp child mappings",
                expected: plan.children.len(),
                actual: set_op.child_output_columns.len(),
            });
        }
        let kind = match set_op.kind {
            PlanSetOpKind::UnionAll => SetOperationKind::UnionAll,
            PlanSetOpKind::Intersect => SetOperationKind::Intersect,
            PlanSetOpKind::IntersectAll => SetOperationKind::IntersectAll,
            PlanSetOpKind::Except => SetOperationKind::Except,
            PlanSetOpKind::ExceptAll => SetOperationKind::ExceptAll,
            PlanSetOpKind::UnionDistinct => {
                return Err(ContractLoweringError::UnsupportedSetOp {
                    detail: "UnionDistinct must be represented as UnionAll plus an explicit distinct aggregate",
                });
            }
        };
        for (child, mapped_columns) in plan.children.iter().zip(&set_op.child_output_columns) {
            require_output_shape("SetOp child", &child.output_columns, mapped_columns)?;
        }
        let inputs = match kind {
            SetOperationKind::UnionAll => self.lower_union_all_inputs(plan, set_op)?,
            SetOperationKind::Intersect
            | SetOperationKind::IntersectAll
            | SetOperationKind::Except
            | SetOperationKind::ExceptAll => self.lower_comparison_set_inputs(plan, set_op)?,
        };
        for input in &inputs {
            if input.fragment != self.current_fragment {
                return Err(ContractLoweringError::UnexpectedFragment {
                    node: "SetOp",
                    expected: self.current_fragment,
                    actual: input.fragment,
                });
            }
        }
        let node = self.fragment_mut().reserve_node_id()?;
        let mut published_types = plan
            .output_columns
            .iter()
            .map(value_type)
            .collect::<Vec<_>>();
        let mut mappings = Vec::with_capacity(inputs.len());
        for (input, mapped_columns) in inputs.iter().zip(&set_op.child_output_columns) {
            let mut mapping = Vec::with_capacity(mapped_columns.len());
            for (ordinal, column) in mapped_columns.iter().enumerate() {
                let value = input.columns.get(&column.column_id).copied().ok_or(
                    ContractLoweringError::UnknownColumnReference(column.column_id),
                )?;
                // Physical join lowering can widen a branch after the
                // optimizer published the set operation's logical columns.
                // The final output admits null if any actual branch does.
                let branch = self.value_declared_type(value)?;
                let published = &mut published_types[ordinal];
                if branch.data_type() != published.data_type() {
                    return Err(ContractLoweringError::OutputColumnMismatch {
                        node: "SetOp",
                        ordinal,
                        detail: format!("branch {branch:?} does not fit output {published:?}"),
                    });
                }
                *published = published
                    .with_nullable(published.nullable() || (branch.nullable()))
                    .expect("validated root NULL contract");
                mapping.push(value);
            }
            mappings.push(mapping.into_boxed_slice());
        }
        let mappings = mappings.into_boxed_slice();
        let mut output = Vec::with_capacity(plan.output_columns.len());
        let mut columns = BTreeMap::new();
        for (ordinal, column) in plan.output_columns.iter().enumerate() {
            let value = match columns.get(&column.column_id).copied() {
                Some(value) => value,
                None => {
                    let value = self.fragment_mut().add_value(
                        published_types[ordinal].clone(),
                        ValueOrigin::NodeOutput {
                            node,
                            output_ordinal: checked_ordinal("SetOp output", ordinal)?,
                        },
                    )?;
                    columns.insert(column.column_id, value);
                    value
                }
            };
            output.push(value);
        }
        let all_singleton = inputs.iter().all(|input| {
            input.properties.distribution == Distribution::Singleton
                && input.properties.row_multiplicity == RowMultiplicity::SingleCopy
        });
        let (required_inputs, output_distribution) = match kind {
            SetOperationKind::UnionAll => (
                inputs
                    .iter()
                    .map(|input| passthrough_requirement(&input.properties))
                    .collect::<Vec<_>>()
                    .into_boxed_slice(),
                if all_singleton {
                    Distribution::Singleton
                } else {
                    Distribution::Unconstrained
                },
            ),
            _ if all_singleton => (
                vec![singleton_requirement(); inputs.len()].into_boxed_slice(),
                Distribution::Singleton,
            ),
            SetOperationKind::Intersect
            | SetOperationKind::IntersectAll
            | SetOperationKind::Except
            | SetOperationKind::ExceptAll => {
                let pattern = occurrence_representatives(&mappings[0]);
                if mappings
                    .iter()
                    .skip(1)
                    .any(|mapping| occurrence_representatives(mapping) != pattern)
                {
                    return Err(ContractLoweringError::InvalidSetOp {
                        detail: "child mappings have different duplicate-occurrence equivalence",
                    });
                }
                let representatives = pattern
                    .iter()
                    .enumerate()
                    .filter_map(|(ordinal, representative)| {
                        (*representative == ordinal).then_some(ordinal)
                    })
                    .collect::<Vec<_>>();
                let mut scheme = None;
                let mut required = Vec::with_capacity(inputs.len());
                for (input, mapping) in inputs.iter().zip(mappings.iter()) {
                    let Distribution::Hash {
                        keys,
                        scheme: input_scheme,
                    } = &input.properties.distribution
                    else {
                        return Err(ContractLoweringError::MissingPlannerFact {
                            node: "SetOp",
                            fact: "singleton inputs or one exact shared hash partition scheme",
                        });
                    };
                    let expected_keys = representatives
                        .iter()
                        .map(|ordinal| mapping[*ordinal])
                        .collect::<Vec<_>>();
                    if keys.as_ref() != expected_keys {
                        return Err(ContractLoweringError::InvalidSetOp {
                            detail: "hash keys do not cover each comparison equivalence class",
                        });
                    }
                    if scheme
                        .as_ref()
                        .is_some_and(|expected| expected != input_scheme)
                    {
                        return Err(ContractLoweringError::InvalidSetOp {
                            detail: "inputs use different hash partition schemes",
                        });
                    }
                    scheme = Some(input_scheme.clone());
                    required.push(PhysicalProperties {
                        local: novarocks_physical_plan::LocalLayout::Unknown,
                        distribution: input.properties.distribution.clone(),
                        row_multiplicity: RowMultiplicity::SingleCopy,
                        ordering: Box::default(),
                    });
                }
                let scheme = scheme.ok_or(ContractLoweringError::MissingPlannerFact {
                    node: "SetOp",
                    fact: "a non-empty exact input partition scheme",
                })?;
                (
                    required.into_boxed_slice(),
                    Distribution::Hash {
                        keys: representatives
                            .iter()
                            .map(|ordinal| output[*ordinal])
                            .collect(),
                        scheme,
                    },
                )
            }
        };
        if kind == SetOperationKind::UnionAll {
            let mut grouped: BTreeMap<ValueId, (bool, Vec<AggregateStateLink>)> = BTreeMap::new();
            for (ordinal, value) in output.iter().enumerate() {
                self.work.flush()?;
                let (complete, links) = grouped.entry(*value).or_insert_with(|| (true, Vec::new()));
                self.work.step()?;
                for (input_ordinal, (input, mapping)) in
                    inputs.iter().zip(mappings.iter()).enumerate()
                {
                    *complete &= self.record_state_link(
                        links,
                        AggregateStateEndpoint {
                            fragment: input.fragment,
                            node: input.node,
                            value: mapping[ordinal],
                        },
                        input_ordinal,
                        ordinal,
                    )?;
                }
            }
            for (value, (complete, links)) in grouped {
                if complete {
                    let endpoint = self.state_endpoint(node, value);
                    self.call_sources
                        .state_sources
                        .transport_observed(
                            endpoint,
                            AggregateStateTransport::UnionAll,
                            links,
                            &mut self.work,
                        )
                        .map_err(Self::state_source_error)?;
                }
            }
        }
        self.fragment_mut().add_row_consuming(
            node,
            inputs.iter().map(|input| input.node).collect(),
            RequiredInputs::Exact(required_inputs),
            output_distribution,
            output.clone().into_boxed_slice(),
            NodeKind::SetOp {
                kind,
                input_mappings: mappings,
            },
        )?;
        let properties = self
            .fragment_mut()
            .node_output_properties(node)
            .expect("the node was just inserted")
            .clone();
        Ok(LoweredNode {
            fragment: self.current_fragment,
            node,
            output: output.into_boxed_slice(),
            columns,
            properties,
            display_names: plan
                .output_columns
                .iter()
                .map(|column| column.name.clone())
                .collect::<Vec<_>>()
                .into_boxed_slice(),
        })
    }

    fn lower_union_all_inputs(
        &mut self,
        plan: &PhysicalPlanNode,
        set_op: &crate::planner::physical::PhysicalSetOpNode,
    ) -> Result<Vec<LoweredNode>, ContractLoweringError> {
        let singleton_inputs = plan
            .children
            .iter()
            .map(|child| self.is_set_op_singleton_source(child))
            .collect::<Result<Vec<_>, _>>()?;
        let mixed = singleton_inputs.iter().any(|singleton| !singleton);
        let mut inputs = Vec::with_capacity(plan.children.len());
        for ((child, columns), singleton) in plan
            .children
            .iter()
            .zip(&set_op.child_output_columns)
            .zip(singleton_inputs)
        {
            let input = if mixed && singleton {
                let source = self.lower_exchange_source(child, "UnionAll")?;
                // Preserve any selected-constant proof at its source. The
                // exchange import carries a value, not its original definition.
                let (source, aligned_columns) =
                    self.align_set_op_exchange_source(source, columns, &plan.output_columns)?;
                self.append_exchange(source, &aligned_columns, ExchangeLayout::RoundRobin)?
            } else {
                let input = self.lower_node(child)?;
                self.align_set_op_branch(input, columns, &plan.output_columns)?
            };
            inputs.push(input);
        }
        Ok(inputs)
    }

    /// These sources have no split or incoming edge to assign their rows to
    /// instances. An independent fragment gives them a single execution.
    fn is_set_op_singleton_source(
        &mut self,
        plan: &PhysicalPlanNode,
    ) -> Result<bool, ContractLoweringError> {
        let mut pending = vec![plan];
        while let Some(node) = pending.pop() {
            self.work.step()?;
            match &node.kind {
                PhysicalPlanKind::Scan(_)
                | PhysicalPlanKind::Redistribute(_)
                | PhysicalPlanKind::CTEConsume(_) => return Ok(false),
                PhysicalPlanKind::Values(_)
                | PhysicalPlanKind::SystemTable(_)
                | PhysicalPlanKind::GenerateSeries(_)
                    if node.children.is_empty() => {}
                _ if node.children.is_empty() => return Ok(false),
                _ => {
                    pending
                        .try_reserve(node.children.len())
                        .map_err(|_| CompileControlError::ResourceExhausted)?;
                    pending.extend(node.children.iter());
                }
            }
        }
        Ok(true)
    }

    fn lower_comparison_set_inputs(
        &mut self,
        plan: &PhysicalPlanNode,
        set_op: &crate::planner::physical::PhysicalSetOpNode,
    ) -> Result<Vec<LoweredNode>, ContractLoweringError> {
        // A naturally partitioned input (for example an inner EXCEPT) lends
        // its space to the shuffles beside it as long as its keys need no cast.
        let mut inputs = Vec::with_capacity(plan.children.len());
        let mut shared_hash_scheme = None;
        let algorithm = PartitionHashAlgorithm::for_grouping_keys(
            plan.output_columns
                .iter()
                .map(|column| column.value_type.data_type()),
        );
        for (child, columns) in plan.children.iter().zip(&set_op.child_output_columns) {
            let needs_exchange = match &child.kind {
                PhysicalPlanKind::Redistribute(redistribute) => {
                    matches!(redistribute.mode, RedistributeMode::Hash { .. })
                }
                _ => {
                    set_op_declared_types_need_cast(columns, &plan.output_columns)
                        && !self.is_set_op_singleton_source(child)?
                }
            };
            if needs_exchange {
                inputs.push(None);
                continue;
            }

            let input = self.lower_node(child)?;
            if let Distribution::Hash { scheme, .. } = &input.properties.distribution {
                if (algorithm == PartitionHashAlgorithm::ExchangeV2)
                    != (scheme.definition.algorithm == PartitionHashAlgorithm::ExchangeV2)
                {
                    return Err(ContractLoweringError::InvalidSetOp {
                        detail: "partitioned set input needs shuffle into its comparison key domain",
                    });
                }
                if self.set_op_branch_needs_cast(&input, columns, &plan.output_columns)? {
                    return Err(ContractLoweringError::InvalidSetOp {
                        detail: "a partitioned input needs alignment before its hash exchange",
                    });
                }
                if shared_hash_scheme
                    .as_ref()
                    .is_some_and(|expected| expected != scheme)
                {
                    return Err(ContractLoweringError::InvalidSetOp {
                        detail: "inputs arrive in different hash partition spaces",
                    });
                }
                shared_hash_scheme = Some(scheme.clone());
                inputs.push(Some(input));
            } else {
                inputs.push(Some(self.align_set_op_branch(
                    input,
                    columns,
                    &plan.output_columns,
                )?));
            }
        }

        if !inputs.iter().any(Option::is_none) {
            return Ok(inputs.into_iter().flatten().collect());
        }
        let scheme = match shared_hash_scheme {
            Some(scheme) => scheme,
            None => self.allocate_exchange_hash_scheme(algorithm)?,
        };
        plan.children
            .iter()
            .zip(&set_op.child_output_columns)
            .zip(inputs)
            .map(|((child, columns), input)| match input {
                Some(input) => Ok(input),
                None => self.lower_comparison_set_exchange(
                    child,
                    columns,
                    &plan.output_columns,
                    scheme.clone(),
                ),
            })
            .collect()
    }

    fn lower_comparison_set_exchange(
        &mut self,
        child: &PhysicalPlanNode,
        columns: &[OutputColumn],
        published: &[OutputColumn],
        scheme: HashPartitionScheme,
    ) -> Result<LoweredNode, ContractLoweringError> {
        let (source, layout) = match &child.kind {
            PhysicalPlanKind::Redistribute(redistribute) => {
                let input = redistribute_input(child, redistribute)?;
                if let PhysicalPlanKind::CTEConsume(consume) = &input.kind
                    && !set_op_declared_types_need_cast(&consume.output_columns, published)
                {
                    let layout = self.redistribute_layout(redistribute, Some(scheme))?;
                    let fused = self.lower_fused_cte_consume(input, consume, layout)?;
                    self.annotate_node(child, &fused)?;
                    return self.require_aligned_set_exchange(fused, columns, published);
                }
                (
                    self.lower_exchange_source(input, "Redistribute")?,
                    Some(self.redistribute_layout(redistribute, Some(scheme.clone()))?),
                )
            }
            _ => {
                let source = self.lower_exchange_source(child, "SetOp")?;
                if !matches!(source.properties.distribution, Distribution::Hash { .. }) {
                    return Err(ContractLoweringError::MissingPlannerFact {
                        node: "SetOp",
                        fact: "a partitioned input for re-shuffling comparison values",
                    });
                }
                (source, None)
            }
        };
        let (source, aligned_columns) =
            self.align_set_op_exchange_source(source, columns, published)?;
        let layout = layout.unwrap_or_else(|| {
            let mut seen = BTreeSet::new();
            let keys = aligned_columns
                .iter()
                .zip(&source.output)
                .filter_map(|(column, &value)| seen.insert(value).then_some(column.column_id))
                .collect();
            ExchangeLayout::Hash { keys, scheme }
        });
        let input = self.append_exchange(source, &aligned_columns, layout)?;
        if matches!(child.kind, PhysicalPlanKind::Redistribute(_)) {
            self.annotate_node(child, &input)?;
        }
        self.require_aligned_set_exchange(input, columns, published)
    }

    fn require_aligned_set_exchange(
        &mut self,
        input: LoweredNode,
        columns: &[OutputColumn],
        published: &[OutputColumn],
    ) -> Result<LoweredNode, ContractLoweringError> {
        if self.set_op_branch_needs_cast(&input, columns, published)? {
            return Err(ContractLoweringError::InvalidSetOp {
                detail: "comparison exchange does not carry the aligned type",
            });
        }
        Ok(input)
    }

    fn align_set_op_exchange_source(
        &mut self,
        source: LoweredNode,
        columns: &[OutputColumn],
        published: &[OutputColumn],
    ) -> Result<(LoweredNode, Vec<OutputColumn>), ContractLoweringError> {
        let destination = self.current_fragment;
        self.current_fragment = source.fragment;
        let source = self.align_set_op_branch(source, columns, published);
        self.current_fragment = destination;
        let source = source?;
        let mut aligned_columns = columns.to_vec();
        for (column, &value) in aligned_columns.iter_mut().zip(&source.output) {
            column.value_type = self.value_declared_type_in(source.fragment, value)?;
        }
        Ok((source, aligned_columns))
    }

    /// The arguments of a call that takes in rows, with one channel for each.
    fn lower_update_arguments(
        &mut self,
        node: NodeId,
        call: &crate::planner::payload::AggregateCall,
        binding: &AggregateBinding,
        logical_source: &LoweredAggregateLogicalSource,
        mut channels: Option<&mut Vec<LoweredOperationalChannel>>,
        visible: &BTreeMap<ColumnId, ValueId>,
    ) -> Result<Vec<novarocks_expression_types::RootOrdinal>, ContractLoweringError> {
        let mut arguments = Vec::with_capacity(call.source.arguments().len());
        for (ordinal, argument) in call.source.arguments().iter().enumerate() {
            let emitted = if let Some(column) = call.source.projected_argument(ordinal) {
                self.lower_projected_aggregate_input(node, column, visible)?
                    .0
            } else {
                self.lower_captured_aggregate_argument(
                    node,
                    argument,
                    ordinal,
                    logical_source,
                    visible,
                )?
            };
            if let Some(channels) = channels.as_deref_mut() {
                let captured = logical_source
                    .captured()
                    .expect("channels belong to a captured call");
                channels.push(self.aggregate_operational_channel(emitted, ordinal, captured)?);
                self.work.step()?;
            }
            arguments.push(self.root_definition(
                node,
                emitted,
                EvaluationDemand::Value,
                binding.argument_scope(ordinal),
            )?);
        }
        Ok(arguments)
    }

    /// Selects the function again from the emitted channels. Their actual
    /// nullability can differ from the logical request, but nothing else.
    fn select_update_call(
        &mut self,
        node: NodeId,
        call: &crate::planner::payload::AggregateCall,
        original: AggregateBinding,
        original_output: &ValueType,
        logical_source: &LoweredAggregateLogicalSource,
        channels: Option<Vec<LoweredOperationalChannel>>,
    ) -> Result<
        (
            AggregateBinding,
            ValueType,
            Option<Arc<CanonicalAggregateOperationalRequest>>,
        ),
        ContractLoweringError,
    > {
        // Merge phases still follow their existing path until their actual
        // producer request can be loaned.
        let (Some(channels), Some(captured)) = (channels, logical_source.captured()) else {
            return Ok((original, original_output.clone(), None));
        };
        let canonical = self.author_canonical_update_aggregate(node, captured, &channels)?;
        let binding = lower_aggregate_binding_from_selection(
            call,
            canonical.selected(),
            original.phase,
            &mut self.work,
        )?;
        let output = binding
            .output_type()
            .ok_or(ContractLoweringError::InvalidAggregate {
                detail: "state-producing aggregate has no state contract",
            })?
            .clone();
        let published = published_value_type(original_output, &output);
        self.work.flush()?;
        if !output.exactly_equals_shared_observed::<ContractLoweringError>(&published, || {
            self.work.step().map_err(ContractLoweringError::from)
        })? {
            return Err(ContractLoweringError::InvalidAggregate {
                detail: "canonical aggregate update changes original logical or nested type facts",
            });
        }
        self.work.step()?;
        self.work.flush()?;
        Ok((binding, output, Some(canonical)))
    }

    fn lower_hash_aggregate(
        &mut self,
        plan: &PhysicalPlanNode,
        aggregate: &crate::planner::physical::PhysicalHashAggregateNode,
    ) -> Result<LoweredNode, ContractLoweringError> {
        expect_children(plan, 1)?;
        require_output_shape(
            "HashAggregate",
            &plan.output_columns,
            &aggregate.output_columns,
        )?;
        // The layout is what this aggregate produces; the output columns are
        // what stands above it. A grouping-set aggregate groups by a grouping
        // id it never publishes, so the layout is a superset and every visible
        // column has to be found in it rather than stand at the same ordinal.
        require_outputs_within_layout(
            "HashAggregate layout",
            &plan.output_columns,
            &aggregate.output_layout,
        )?;
        if aggregate.group_by.len() != aggregate.output_layout.group_key_columns.len()
            || aggregate.aggregates.len() != aggregate.output_layout.aggregate_columns.len()
            || aggregate.state_inputs.len() != aggregate.aggregates.len()
        {
            return Err(ContractLoweringError::InvalidAggregate {
                detail: "group/call/merge arities differ from the output layout",
            });
        }

        // DISTINCT rollups can update and merge different calls in one node.
        // The selected input, not the position of the call, determines its action.
        let phases = aggregate
            .state_inputs
            .iter()
            .map(|input| {
                Ok(match (aggregate.mode, input) {
                    (AggMode::Single, None) | (AggMode::Global, None) => AggregatePhase::Single,
                    (AggMode::Local | AggMode::DistinctGlobal | AggMode::DistinctLocal, None) => {
                        AggregatePhase::Partial
                    }
                    (AggMode::Global, Some(_)) => AggregatePhase::Final,
                    (AggMode::DistinctGlobal | AggMode::DistinctLocal, Some(_)) => {
                        AggregatePhase::Intermediate
                    }
                    (AggMode::Single | AggMode::Local, Some(_)) => {
                        return Err(ContractLoweringError::InvalidAggregate {
                            detail: "single or local aggregate consumes an intermediate state",
                        });
                    }
                })
            })
            .collect::<Result<Vec<_>, _>>()?;
        let child = self.lower_node(&plan.children[0])?;
        let child = if mode_completes_groups(aggregate.mode) && aggregate.group_by.is_empty() {
            self.ensure_singleton(child, &plan.children[0].output_columns)?
        } else {
            child
        };
        if child.fragment != self.current_fragment {
            return Err(ContractLoweringError::UnexpectedFragment {
                node: "HashAggregate",
                expected: self.current_fragment,
                actual: child.fragment,
            });
        }

        // An aggregate groups by values that reach it, never by an expression
        // it evaluates itself: its own port carries only what its calls
        // produce and what its input passed through. A statement that groups
        // by an expression gets that expression materialized below it.
        let group_keys = aggregate.group_by.iter().collect::<Vec<_>>();
        let (child, materialized_keys) = self.materialize_derived_keys(child, &group_keys)?;

        let node = self.fragment_mut().reserve_node_id()?;
        let mut group_by = Vec::with_capacity(aggregate.group_by.len());
        let mut group_input_values = Vec::with_capacity(aggregate.group_by.len());
        let mut output = Vec::with_capacity(plan.output_columns.len());
        let mut columns = BTreeMap::new();
        for (ordinal, (expression, column)) in aggregate
            .group_by
            .iter()
            .zip(&aggregate.output_layout.group_key_columns)
            .enumerate()
        {
            if expression_type(expression) != value_type(column) {
                return Err(ContractLoweringError::ExpressionTypeMismatch {
                    context: format!("HashAggregate group key {ordinal}"),
                    expected: value_type(column),
                    actual: expression_type(expression),
                });
            }
            let input_value = match materialized_keys[ordinal] {
                Some(value) => Some(value),
                None => identity_column_ref(expression)
                    .map(|column_id| {
                        child
                            .columns
                            .get(&column_id)
                            .copied()
                            .ok_or(ContractLoweringError::UnknownColumnReference(column_id))
                    })
                    .transpose()?,
            };
            let expression_id = match input_value {
                Some(value) => {
                    let ty = self.value_declared_type(value)?;
                    self.add_unscoped_expression(node, ty, ContractExprKind::input(value))?
                }
                None => self.lower_expression(node, expression, &child.columns)?,
            };
            let expression_root = self.root_definition(
                node,
                expression_id,
                EvaluationDemand::Value,
                RootScope::Port(0),
            )?;
            let value = match input_value {
                Some(value) => value,
                None => {
                    let ty = published_value_type(
                        &value_type(column),
                        &self.expression_value_type(node, expression_id)?,
                    );
                    self.fragment_mut().add_value(
                        ty,
                        ValueOrigin::Expr {
                            node,
                            root: expression_root,
                        },
                    )?
                }
            };
            insert_output_column("HashAggregate", ordinal, column, value, &mut columns)?;
            group_by.push((expression_root, value));
            group_input_values.push(input_value);
            output.push(value);
        }

        let mut calls = Vec::with_capacity(aggregate.aggregates.len());
        for (call_ordinal, ((call, column), phase)) in aggregate
            .aggregates
            .iter()
            .zip(&aggregate.output_layout.aggregate_columns)
            .zip(phases)
            .enumerate()
        {
            if call.output_column_id != column.column_id {
                return Err(ContractLoweringError::OutputColumnMismatch {
                    node: "HashAggregate",
                    ordinal: call_ordinal + aggregate.group_by.len(),
                    detail: "call output identity differs from the output layout".into(),
                });
            }
            let original_binding = lower_aggregate_binding(call, phase, &mut self.work)?;
            let logical_source = self.capture_aggregate_source(&call.source)?;
            let mut channels =
                if phase.consumes_logical_arguments() && logical_source.captured().is_some() {
                    Some(self.reserve_call_channels(
                        call.source.arguments().len() + call.source.order_by().len(),
                    )?)
                } else {
                    None
                };
            let mut arguments = Vec::new();
            let mut order_by = Vec::new();
            let mut state_input = None;
            let mut state_definition = None;
            let mut filter_root = None;
            let mut filter_demand = None;
            if phase.consumes_logical_arguments() {
                if call.source.filter().is_some() != call.source.filter_input().is_some() {
                    return Err(ContractLoweringError::InvalidAggregate {
                        detail: "aggregate FILTER differs from its projected input",
                    });
                }
                arguments = self.lower_update_arguments(
                    node,
                    call,
                    &original_binding,
                    &logical_source,
                    channels.as_mut(),
                    &child.columns,
                )?;
                order_by = call
                    .source
                    .order_by()
                    .iter()
                    .enumerate()
                    .map(|(ordinal, item)| {
                        Ok(SortExpr {
                            expr: {
                                let projected = call.source.projected_order_key(ordinal);
                                let ordinal = call.source.arguments().len() + ordinal;
                                let emitted = if let Some(column) = projected {
                                    self.lower_projected_aggregate_input(
                                        node,
                                        column,
                                        &child.columns,
                                    )?
                                    .0
                                } else {
                                    self.lower_captured_aggregate_argument(
                                        node,
                                        &item.expr,
                                        ordinal,
                                        &logical_source,
                                        &child.columns,
                                    )?
                                };
                                if let Some(channels) = &mut channels {
                                    channels.push(
                                        self.aggregate_operational_channel(
                                            emitted,
                                            ordinal,
                                            logical_source
                                                .captured()
                                                .expect("Update capture checked above"),
                                        )?,
                                    );
                                    self.work.step()?;
                                }
                                self.root_definition(
                                    node,
                                    emitted,
                                    EvaluationDemand::Value,
                                    RootScope::Port(0),
                                )?
                            },
                            direction: if item.asc {
                                SortDirection::Ascending
                            } else {
                                SortDirection::Descending
                            },
                            null_ordering: if item.nulls_first {
                                NullOrdering::First
                            } else {
                                NullOrdering::Last
                            },
                        })
                    })
                    .collect::<Result<Vec<_>, ContractLoweringError>>()?;
                if let Some(column) = call.source.filter_input() {
                    let (predicate, input) =
                        self.lower_projected_aggregate_input(node, column, &child.columns)?;
                    let root = self.root_definition(
                        node,
                        predicate,
                        EvaluationDemand::TruthOnly,
                        RootScope::Port(0),
                    )?;
                    filter_root = Some(root);
                    filter_demand = Some(AggregateRuntimeDemand::FilteredUpdate { root, input });
                }
            } else {
                // Bind the selected intermediate column even when its position
                // changed in a projection, exchange or set operation.
                let state_column = aggregate.state_inputs[call_ordinal].ok_or(
                    ContractLoweringError::InvalidAggregate {
                        detail: "state-consuming aggregate has no selected input column",
                    },
                )?;
                let state = child
                    .columns
                    .get(&state_column)
                    .copied()
                    .ok_or(ContractLoweringError::UnknownColumnReference(state_column))?;
                state_input = Some(AggregateStateEndpoint {
                    fragment: child.fragment,
                    node: child.node,
                    value: state,
                });
                let state_type = self.value_declared_type(state)?;
                if original_binding
                    .intermediate_type()
                    .is_none_or(|state| state_type.data_type() != state.data_type())
                {
                    return Err(ContractLoweringError::InvalidAggregate {
                        detail: "state-consuming aggregate reads a state of another type",
                    });
                }
                let definition =
                    self.add_unscoped_expression(node, state_type, ContractExprKind::input(state))?;
                state_definition = Some(definition);
                arguments.push(self.root_definition(
                    node,
                    definition,
                    EvaluationDemand::Value,
                    RootScope::Port(0),
                )?);
                for (ordinal, body) in call.source.arguments().iter().enumerate() {
                    if matches!(body.kind, ExprKind::LambdaFunction { .. }) {
                        let definition = self.lower_expression(node, body, &child.columns)?;
                        arguments.push(self.root_definition(
                            node,
                            definition,
                            EvaluationDemand::Value,
                            RootScope::AggregateCallback(ordinal as u32),
                        )?);
                    }
                }
            }
            let call_id = self.allocate_aggregate_call()?;
            let original_output_type = original_binding
                .output_type()
                .ok_or(ContractLoweringError::InvalidAggregate {
                    detail: "state-producing aggregate has no state contract",
                })?
                .clone();
            // The column may admit null this phase's output never produces
            // -- a count standing where the statement types a nullable
            // integer is sound. It may not claim the reverse, and the type
            // itself must be the one this phase produces.
            let layout = value_type(column);
            if layout.data_type() != original_output_type.data_type()
                || (original_output_type.nullable() && !layout.nullable())
            {
                return Err(ContractLoweringError::OutputColumnMismatch {
                    node: "HashAggregate",
                    ordinal: call_ordinal + aggregate.group_by.len(),
                    detail: format!(
                        "aggregate {} phase output type {original_output_type:?} differs from layout {layout:?}",
                        call.name
                    ),
                });
            }
            let (binding, expected_output_type, canonical) = self.select_update_call(
                node,
                call,
                original_binding,
                &original_output_type,
                &logical_source,
                channels,
            )?;
            let origin = if phase.produces_final_result() {
                ValueOrigin::AggregateResult { call: call_id }
            } else {
                ValueOrigin::AggregateState {
                    call: call_id,
                    phase,
                }
            };
            let value = self
                .fragment_mut()
                .add_value(expected_output_type, origin)?;
            insert_output_column(
                "HashAggregate",
                call_ordinal + aggregate.group_by.len(),
                column,
                value,
                &mut columns,
            )?;
            output.push(value);
            let site = novarocks_physical_plan::PhysicalCallSite::Aggregate {
                node,
                call: u32::try_from(call_ordinal)
                    .map_err(|_| CompileControlError::ResourceExhausted)?,
            };
            let runtime = if phase.consumes_logical_arguments() {
                filter_demand.unwrap_or(AggregateRuntimeDemand::Update)
            } else {
                AggregateRuntimeDemand::ExpressionState(
                    state_definition.expect("state phase emitted its original source definition"),
                )
            };
            self.record_aggregate_source(
                site,
                LoweredAggregateSourceEntry {
                    logical: logical_source,
                    canonical,
                    phase,
                    runtime,
                    target: AggregateSourceTarget::Aggregate(call_id),
                },
            )?;
            if let Some(input) = state_input {
                self.call_sources
                    .state_sources
                    .input_observed(self.current_fragment, site, input, &mut self.work)
                    .map_err(Self::state_source_error)?;
            }
            if !phase.produces_final_result() {
                let endpoint = self.state_endpoint(node, value);
                self.call_sources
                    .state_sources
                    .emission_observed(endpoint, site, &mut self.work)
                    .map_err(Self::state_source_error)?;
            }
            calls.push(ContractAggregateCall {
                filter_root,
                id: call_id,
                binding,
                arguments: arguments.into_boxed_slice(),
                // DISTINCT is applied where the values are, by the phase
                // that reads them. What a merging phase reads is a state
                // whose function identity already says it was built from
                // distinct values, so it does not dedup again.
                distinct: call.distinct && phase.consumes_logical_arguments(),
                order_by: order_by.into_boxed_slice(),
                output: value,
            });
        }

        let completes_groups = mode_completes_groups(aggregate.mode);
        let required_distribution = if completes_groups {
            if group_by.is_empty() {
                if child.properties.distribution != Distribution::Singleton {
                    return Err(ContractLoweringError::PropertyRequirementUnsatisfied {
                        node: "HashAggregate",
                        detail: "global scalar aggregate input is not singleton",
                    });
                }
            } else {
                let keys = group_input_values
                    .iter()
                    .map(|value| {
                        value.ok_or(ContractLoweringError::PropertyRequirementUnsatisfied {
                            node: "HashAggregate",
                            detail: "final grouping expression is not a direct input value",
                        })
                    })
                    .collect::<Result<Vec<_>, _>>()?;
                let group_types = keys
                    .iter()
                    .map(|key| self.value_declared_type_in(child.fragment, *key))
                    .collect::<Result<Vec<_>, _>>()?;
                let identity = PartitionHashAlgorithm::for_grouping_value_types(&group_types);
                let colocated = match (&child.properties.distribution, identity) {
                    (
                        Distribution::Hash {
                            keys: placed,
                            scheme,
                        },
                        PartitionHashAlgorithm::VariantGroupingV1,
                    ) => {
                        placed.as_ref() == keys.as_slice()
                            && scheme.definition.algorithm == identity
                    }
                    (Distribution::Singleton, _) => true,
                    (_, PartitionHashAlgorithm::VariantGroupingV1) => false,
                    (
                        Distribution::Hash {
                            keys: placed,
                            scheme,
                        },
                        _,
                    ) => {
                        let placement_types = placed
                            .iter()
                            .map(|key| self.value_declared_type_in(child.fragment, *key))
                            .collect::<Result<Vec<_>, _>>()?;
                        let placement =
                            PartitionHashAlgorithm::for_grouping_value_types(&placement_types);
                        (placement != PartitionHashAlgorithm::ExchangeV2
                            || scheme.definition.algorithm == placement)
                            && distribution_colocates(&child.properties.distribution, &keys)
                    }
                    _ => distribution_colocates(&child.properties.distribution, &keys),
                };
                if !colocated {
                    return Err(ContractLoweringError::PropertyRequirementUnsatisfied {
                        node: "HashAggregate",
                        detail: "final grouping keys lack exact co-location in the required hash space",
                    });
                }
            }
            child.properties.distribution.clone()
        } else {
            Distribution::Unconstrained
        };
        let required = PhysicalProperties {
            local: novarocks_physical_plan::LocalLayout::Unknown,
            distribution: required_distribution,
            row_multiplicity: RowMultiplicity::SingleCopy,
            ordering: Box::default(),
        };
        require_single_copy_input("HashAggregate", &child.properties)?;
        let output_distribution = aggregate_output_distribution(&child.properties, &output);
        self.fragment_mut().add_row_consuming(
            node,
            Box::from([child.node]),
            RequiredInputs::Exact(Box::from([required])),
            output_distribution,
            output.clone().into_boxed_slice(),
            NodeKind::Aggregate {
                group_by: group_by.into_boxed_slice(),
                calls: calls.into_boxed_slice(),
                grouping: if completes_groups {
                    AggregateGrouping::Complete
                } else {
                    AggregateGrouping::Partial
                },
                empty_groups: aggregate
                    .output_layout
                    .empty_groups
                    .iter()
                    .map(|keys| keys.clone().into_boxed_slice())
                    .collect(),
            },
        )?;
        let properties = self
            .fragment_mut()
            .node_output_properties(node)
            .expect("the node was just inserted")
            .clone();
        for intent in &aggregate.topn_runtime_filter_builds {
            if self.unstatable_runtime_filters.contains(&intent.filter_id) {
                continue;
            }
            let group_key_ordinal = u32::try_from(intent.group_key_ordinal).map_err(|_| {
                ContractLoweringError::InvalidRuntimeFilter {
                    id: intent.filter_id,
                    detail: "Aggregate TopN group-key ordinal exceeds u32".to_string(),
                }
            })?;
            let input_value = group_input_values
                .get(intent.group_key_ordinal)
                .copied()
                .flatten()
                .ok_or_else(|| ContractLoweringError::InvalidRuntimeFilter {
                    id: intent.filter_id,
                    detail: "Aggregate TopN key is not one direct lowered ValueId".to_string(),
                })?;
            let intent_input = identity_column_ref(&intent.group_key_expr)
                .and_then(|column| child.columns.get(&column))
                .copied();
            if intent_input != Some(input_value) {
                return Err(ContractLoweringError::InvalidRuntimeFilter {
                    id: intent.filter_id,
                    detail: "Aggregate TopN intent differs from the exact frozen group key"
                        .to_string(),
                });
            }
            let pending = PendingRuntimeFilterBuild::AggregateTopN {
                fragment: self.current_fragment,
                node,
                group_key_ordinal,
                input_value,
                limit: intent.limit.get(),
                direction: match intent.direction {
                    crate::planner::runtime_filter::contract::SortDirection::Ascending => {
                        SortDirection::Ascending
                    }
                    crate::planner::runtime_filter::contract::SortDirection::Descending => {
                        SortDirection::Descending
                    }
                },
                null_ordering: match intent.null_order {
                    crate::planner::runtime_filter::contract::NullOrder::First => {
                        NullOrdering::First
                    }
                    crate::planner::runtime_filter::contract::NullOrder::Last => NullOrdering::Last,
                },
            };
            if self
                .runtime_filter_builds
                .insert(intent.filter_id, pending)
                .is_some()
            {
                return Err(ContractLoweringError::InvalidRuntimeFilter {
                    id: intent.filter_id,
                    detail: "more than one producer owns the filter".to_string(),
                });
            }
        }
        // What stands above this aggregate reads its layout, not the shorter
        // list it publishes: the planner writes a pass-through node's columns
        // against what the operator materializes, and narrows only at a
        // projection, which selects by column identity anyway.
        Ok(LoweredNode {
            fragment: self.current_fragment,
            node,
            output: output.into_boxed_slice(),
            columns,
            properties,
            display_names: aggregate
                .output_layout
                .group_key_columns
                .iter()
                .chain(&aggregate.output_layout.aggregate_columns)
                .map(|column| column.name.clone())
                .collect::<Vec<_>>()
                .into_boxed_slice(),
        })
    }

    fn lower_system_table(
        &mut self,
        plan: &PhysicalPlanNode,
        table: &crate::planner::system_relation::PhysicalSystemTableNode,
    ) -> Result<LoweredNode, ContractLoweringError> {
        use crate::planner::system_relation::PhysicalSystemTableState;
        use novarocks_physical_plan::{BuildError, SystemRelationData};
        expect_children(plan, 0)?;
        require_output_shape("SystemTable", &plan.output_columns, &table.relation.columns)?;
        if table.relation.required_columns.len() != plan.output_columns.len() {
            return Err(BuildError::SystemRelation("system relation ordinal width differs").into());
        }
        let node = self.fragment_mut().reserve_node_id()?;
        let mut column_values = BTreeMap::new();
        let mut output = Vec::with_capacity(plan.output_columns.len());
        let mut fields = Vec::with_capacity(plan.output_columns.len());
        for (ordinal, (column, &source_ordinal)) in plan
            .output_columns
            .iter()
            .zip(&table.relation.required_columns)
            .enumerate()
        {
            self.work.step()?;
            let declared = table
                .relation
                .declaration
                .columns
                .get(source_ordinal)
                .ok_or(BuildError::SystemRelation(
                    "system relation ordinal is outside declaration",
                ))?;
            if column.value_type != declared.value_type {
                return Err(BuildError::SystemRelation(
                    "system relation complete type differs from declaration",
                )
                .into());
            }
            if column_values.contains_key(&column.column_id) {
                return Err(ContractLoweringError::DuplicateColumnDefinition {
                    node: "SystemTable",
                    column: column.column_id,
                });
            }
            let value = self.fragment_mut().add_value(
                value_type(column),
                ValueOrigin::NodeOutput {
                    node,
                    output_ordinal: checked_ordinal("SystemTable output", ordinal)?,
                },
            )?;
            column_values.insert(column.column_id, value);
            output.push(value);
            // The data schema keeps original declaration names, independent of SQL aliases.
            fields.push(std::sync::Arc::new(
                declared.value_type.try_to_field(&declared.name)?,
            ));
        }
        let data = match &table.state {
            PhysicalSystemTableState::Planning => SystemRelationData::Deferred,
            PhysicalSystemTableState::Finalized { batches, storage } => {
                SystemRelationData::Batches {
                    batches: batches.clone(),
                    storage: storage.clone(),
                }
            }
        };
        self.fragment_mut().add_system_relation(
            node,
            output.clone().into_boxed_slice(),
            fields.into(),
            data,
        )?;
        let properties = self
            .fragment_mut()
            .node_output_properties(node)
            .expect("the node was just inserted")
            .clone();
        Ok(LoweredNode {
            fragment: self.current_fragment,
            node,
            output: output.into_boxed_slice(),
            columns: column_values,
            properties,
            display_names: plan
                .output_columns
                .iter()
                .map(|column| column.name.clone())
                .collect::<Vec<_>>()
                .into_boxed_slice(),
        })
    }

    fn lower_values(
        &mut self,
        plan: &PhysicalPlanNode,
        values: &crate::planner::payload::PlanValuesNode,
    ) -> Result<LoweredNode, ContractLoweringError> {
        expect_children(plan, 0)?;
        require_output_shape("Values", &plan.output_columns, &values.columns)?;

        let node = self.fragment_mut().reserve_node_id()?;
        let mut column_values = BTreeMap::new();
        let mut output = Vec::with_capacity(plan.output_columns.len());
        for (ordinal, column) in plan.output_columns.iter().enumerate() {
            if column_values.contains_key(&column.column_id) {
                return Err(ContractLoweringError::DuplicateColumnDefinition {
                    node: "Values",
                    column: column.column_id,
                });
            }
            let value = self.fragment_mut().add_value(
                value_type(column),
                ValueOrigin::NodeOutput {
                    node,
                    output_ordinal: checked_ordinal("Values output", ordinal)?,
                },
            )?;
            column_values.insert(column.column_id, value);
            output.push(value);
        }

        // Only newly authored syntax literals share these column-local runs.
        // Expressions are still registered in the original row-major order;
        // admitted constants and nonliteral cells keep their original authors.
        let mut literal_runs = Vec::new();
        self.work.flush()?;
        literal_runs
            .try_reserve_exact(plan.output_columns.len())
            .map_err(|_| CompileControlError::ResourceExhausted)?;
        for _ in &plan.output_columns {
            self.work.step()?;
            literal_runs.push(None);
        }
        self.work.flush()?;
        let mut rows = Vec::with_capacity(values.rows.len());
        for (row_ordinal, row) in values.rows.iter().enumerate() {
            if row.len() != plan.output_columns.len() {
                return Err(ContractLoweringError::ArityMismatch {
                    context: "Values row",
                    expected: plan.output_columns.len(),
                    actual: row.len(),
                });
            }
            self.work.step()?;
            let mut lowered_row = Vec::with_capacity(row.len());
            for (column_ordinal, expression) in row.iter().enumerate() {
                let expected = value_type(&plan.output_columns[column_ordinal]);
                let literal_type =
                    self.values_literal_type(expression, &expected, row_ordinal, column_ordinal)?;
                let lowered = match literal_type {
                    Some(ty) if crate::constant::syntax_run_carrier(ty.data_type()) => {
                        let cached = &mut literal_runs[column_ordinal];
                        let reused = cached.as_ref().is_some_and(
                            |(start, pool): &(usize, novarocks_constant_types::ConstantPool)| {
                                row_ordinal >= *start && row_ordinal - *start < pool.array().len()
                            },
                        );
                        if !reused {
                            let pool = self.author_values_literal_run(
                                values,
                                row_ordinal,
                                column_ordinal,
                                &ty,
                            )?;
                            *cached = Some((row_ordinal, pool));
                        }
                        let (start, pool) =
                            cached.as_ref().expect("original literal run was installed");
                        let ordinal = checked_ordinal("Values literal run", row_ordinal - *start)?;
                        let value = pool.value(ordinal)?;
                        self.lower_constant_expression(node, &value, ty)?
                    }
                    Some(ty) => {
                        let ExprKind::Literal(literal) = &expression.kind else {
                            unreachable!(
                                "the original position contract selected a syntax literal"
                            );
                        };
                        self.author_literal_expression(node, literal, ty)?
                    }
                    None => self.lower_values_expression(node, expression, &expected)?,
                };
                let root = self.root_definition(
                    node,
                    lowered,
                    EvaluationDemand::Value,
                    RootScope::AllPorts,
                )?;
                lowered_row.push(root);
            }
            rows.push(lowered_row.into_boxed_slice());
        }

        let _properties = singleton_properties();
        self.fragment_mut().add_values(
            node,
            rows.into_boxed_slice(),
            output.clone().into_boxed_slice(),
        )?;
        let properties = self
            .fragment_mut()
            .node_output_properties(node)
            .expect("the node was just inserted")
            .clone();
        Ok(LoweredNode {
            fragment: self.current_fragment,
            node,
            output: output.into_boxed_slice(),
            columns: column_values,
            properties,
            display_names: plan
                .output_columns
                .iter()
                .map(|column| column.name.clone())
                .collect::<Vec<_>>()
                .into_boxed_slice(),
        })
    }

    fn lower_filter(
        &mut self,
        plan: &PhysicalPlanNode,
        predicate: &TypedExpr,
    ) -> Result<LoweredNode, ContractLoweringError> {
        expect_children(plan, 1)?;
        let child = self.lower_node(&plan.children[0])?;
        require_passthrough_shape("Filter", &plan.output_columns, &plan.children[0])?;
        if *predicate.value_type.data_type() != DataType::Boolean {
            return Err(ContractLoweringError::PredicateIsNotBoolean {
                actual: predicate.value_type.data_type().clone(),
            });
        }

        let node = self.fragment_mut().reserve_node_id()?;
        // Split the top-level conjunction here rather than lowering one nested
        // expression: the filter owns the conjunct list, so consumers that
        // reason per conjunct never have to re-split a tree.
        let predicates = self.lower_boolean_connective(
            node,
            predicate,
            crate::common::BooleanOp::And,
            &child.columns,
        )?;
        let mut roots = Vec::with_capacity(predicates.len());
        for definition in predicates {
            roots.push(self.root_definition(
                node,
                definition,
                EvaluationDemand::TruthOnly,
                RootScope::Port(0),
            )?);
        }
        self.fragment_mut()
            .add_filter(node, child.node, roots.into_boxed_slice())?;
        let properties = self
            .fragment_mut()
            .node_output_properties(node)
            .expect("the filter was just inserted")
            .clone();
        Ok(LoweredNode {
            fragment: self.current_fragment,
            node,
            output: child.output,
            columns: child.columns,
            properties,
            display_names: child.display_names,
        })
    }

    /// Prove NULL from the actual selected checked constants, never from a
    /// nullable declaration or a computation that could fail when evaluated.
    fn set_op_value_is_constant_null(
        &mut self,
        value: ValueId,
    ) -> Result<bool, ContractLoweringError> {
        self.work.step()?;
        let origin = self
            .fragment_mut()
            .value(value)
            .ok_or(ContractLoweringError::IdentitySpaceExhausted("value"))?
            .origin
            .clone();
        match origin {
            ValueOrigin::Expr { node, root } => {
                self.lowered_expression_is_constant_null(node, root)
            }
            ValueOrigin::NodeOutput {
                node,
                output_ordinal,
            } => {
                let definition = self.fragments[&self.current_fragment]
                    .construction_node(node)
                    .ok_or(ContractLoweringError::IdentitySpaceExhausted("node"))?;
                let NodeKind::Values { rows } = &definition.kind else {
                    return Ok(false);
                };
                if rows.is_empty() {
                    return Ok(false);
                }
                let mut expressions = Vec::new();
                for row in rows {
                    self.work.step()?;
                    expressions.push(*row.get(output_ordinal as usize).ok_or(
                        ContractLoweringError::IdentitySpaceExhausted("Values column"),
                    )?);
                }
                for expression in expressions {
                    if !self.lowered_expression_is_constant_null(node, expression)? {
                        return Ok(false);
                    }
                }
                Ok(true)
            }
            _ => Ok(false),
        }
    }

    fn lowered_expression_is_constant_null(
        &mut self,
        node: NodeId,
        root: RootOrdinal,
    ) -> Result<bool, ContractLoweringError> {
        self.work.step()?;
        let definition = super::unit_source::UnitDefinitions::from_draft(
            &self.fragments[&self.current_fragment],
            node,
        )
        .root_definition(root)
        .ok_or(ContractLoweringError::IdentitySpaceExhausted(
            "expression root",
        ))?;
        let ContractExprKind::Constant(reference) = definition.kind else {
            return Ok(false);
        };
        let ty = definition.ty.clone();
        let value =
            self.constant_emission
                .pools()
                .resolve_observed(reference, &ty, &mut self.work)?;
        self.work.flush()?;
        let null = value.is_null_observed(CompilePhase::Validate, self.control)?;
        self.work.flush()?;
        Ok(null)
    }

    /// Cast one set-operation branch's columns to the types the operation
    /// publishes.
    ///
    /// Returns the branch unchanged where every column already answers with
    /// the published type.
    fn set_op_branch_needs_cast(
        &mut self,
        branch: &LoweredNode,
        mapped_columns: &[OutputColumn],
        output_columns: &[OutputColumn],
    ) -> Result<bool, ContractLoweringError> {
        for (column, published) in mapped_columns.iter().zip(output_columns) {
            let value = branch.columns.get(&column.column_id).copied().ok_or(
                ContractLoweringError::UnknownColumnReference(column.column_id),
            )?;
            let actual = self.value_declared_type(value)?;
            if actual != set_op_comparison_type(published, &actual) {
                return Ok(true);
            }
        }
        Ok(false)
    }

    fn align_set_op_branch(
        &mut self,
        branch: LoweredNode,
        mapped_columns: &[OutputColumn],
        output_columns: &[OutputColumn],
    ) -> Result<LoweredNode, ContractLoweringError> {
        if !self.set_op_branch_needs_cast(&branch, mapped_columns, output_columns)? {
            return Ok(branch);
        }

        let node = self.fragment_mut().reserve_node_id()?;
        let mut expressions = Vec::with_capacity(mapped_columns.len());
        let mut output = Vec::with_capacity(mapped_columns.len());
        let mut columns = BTreeMap::new();
        for (column, published) in mapped_columns.iter().zip(output_columns) {
            let source = branch.columns.get(&column.column_id).copied().ok_or(
                ContractLoweringError::UnknownColumnReference(column.column_id),
            )?;
            let source_type = self.value_declared_type(source)?;
            let published_type = set_op_comparison_type(published, &source_type);
            // A selected checked NULL has no payload to convert. Keep the
            // branch itself evaluated, but author its aligned output in the
            // published type, just as lower_expression_as does for syntax NULL.
            // Nullable types and computed expressions do not establish this fact.
            let known_null =
                source_type != published_type && self.set_op_value_is_constant_null(source)?;
            let expression = if known_null {
                self.author_literal_expression(node, &LiteralValue::Null, published_type.clone())?
            } else {
                self.add_unscoped_expression(
                    node,
                    source_type.clone(),
                    ContractExprKind::input(source),
                )?
            };
            let expression = if source_type == published_type || known_null {
                expression
            } else {
                self.convert_expression_to(
                    node,
                    expression,
                    &published_type,
                    novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
                    None,
                )?
            };
            let root = self.root_definition(
                node,
                expression,
                EvaluationDemand::Value,
                RootScope::Port(0),
            )?;
            let value = if source_type == published_type {
                source
            } else {
                self.fragment_mut()
                    .add_value(published_type, ValueOrigin::Expr { node, root })?
            };
            expressions.push((root, value));
            output.push(value);
            columns.insert(column.column_id, value);
        }
        self.record_state_projection(node, &branch, &expressions)?;
        self.fragment_mut().add_project(
            node,
            branch.node,
            expressions.into_boxed_slice(),
            output.clone().into_boxed_slice(),
        )?;
        let properties = self
            .fragment_mut()
            .node_output_properties(node)
            .expect("the projection was just inserted")
            .clone();
        Ok(LoweredNode {
            fragment: self.current_fragment,
            node,
            output: output.into_boxed_slice(),
            columns,
            properties,
            display_names: branch.display_names,
        })
    }

    /// Materialize the group keys this aggregate cannot evaluate itself.
    ///
    /// Returns the input the aggregate should read and, per group-by ordinal,
    /// the value that now carries that key -- `None` where the key already
    /// reached the aggregate as a column of its input.
    fn materialize_derived_keys(
        &mut self,
        child: LoweredNode,
        keys: &[&TypedExpr],
    ) -> Result<(LoweredNode, Vec<Option<ValueId>>), ContractLoweringError> {
        let derived = keys
            .iter()
            .map(|expression| {
                identity_column_ref(expression)
                    .is_none_or(|column| !child.columns.contains_key(&column))
            })
            .collect::<Vec<_>>();
        if !derived.iter().any(|derived| *derived) {
            return Ok((child, vec![None; keys.len()]));
        }

        let node = self.fragment_mut().reserve_node_id()?;
        let mut expressions = Vec::with_capacity(child.columns.len() + keys.len());
        let mut output = Vec::with_capacity(child.columns.len() + keys.len());
        let mut passed = BTreeSet::new();
        for value in child.columns.values().copied() {
            if !passed.insert(value) {
                continue;
            }
            let ty = self.value_declared_type(value)?;
            let expression =
                self.add_unscoped_expression(node, ty, ContractExprKind::input(value))?;
            let expression_root = self.root_definition(
                node,
                expression,
                EvaluationDemand::Value,
                RootScope::Port(0),
            )?;
            expressions.push((expression_root, value));
            output.push(value);
        }

        let mut materialized = Vec::with_capacity(keys.len());
        for (expression, derived) in keys.iter().zip(&derived) {
            if !derived {
                materialized.push(None);
                continue;
            }
            let expression_id = self.lower_expression(node, expression, &child.columns)?;
            let expression_root = self.root_definition(
                node,
                expression_id,
                EvaluationDemand::Value,
                RootScope::Port(0),
            )?;
            let ty = published_value_type(
                &expression_type(expression),
                &self.expression_value_type(node, expression_id)?,
            );
            let value = self.fragment_mut().add_value(
                ty,
                ValueOrigin::Expr {
                    node,
                    root: expression_root,
                },
            )?;
            expressions.push((expression_root, value));
            output.push(value);
            materialized.push(Some(value));
        }

        self.record_state_projection(node, &child, &expressions)?;
        self.fragment_mut().add_project(
            node,
            child.node,
            expressions.into_boxed_slice(),
            output.clone().into_boxed_slice(),
        )?;
        let properties = self
            .fragment_mut()
            .node_output_properties(node)
            .expect("the projection was just inserted")
            .clone();
        Ok((
            LoweredNode {
                fragment: self.current_fragment,
                node,
                output: output.into_boxed_slice(),
                columns: child.columns,
                properties,
                display_names: child.display_names,
            },
            materialized,
        ))
    }

    fn lower_persistent_grouping_hash(
        &mut self,
        plan: &PhysicalPlanNode,
        hash: &crate::optimizer::operator::PersistentGroupingHashOp,
    ) -> Result<LoweredNode, ContractLoweringError> {
        expect_children(plan, 1)?;
        require_output_shape(
            "PersistentGroupingHash",
            &plan.output_columns,
            &hash.output_columns,
        )?;
        let mut child = self.lower_node(&plan.children[0])?;
        let Some((output, prefix)) = plan.output_columns.split_last() else {
            return Err(invalid_write(
                "persistent grouping hash has no output column".into(),
            ));
        };
        require_output_shape(
            "PersistentGroupingHash input",
            prefix,
            &plan.children[0].output_columns,
        )?;
        let key_inputs = hash
            .key_columns
            .iter()
            .map(|column| {
                child
                    .columns
                    .get(column)
                    .copied()
                    .ok_or(ContractLoweringError::UnknownColumnReference(*column))
            })
            .collect::<Result<Box<[_]>, _>>()?;
        let node = self.fragment_mut().reserve_node_id()?;
        let output_key = self.fragment_mut().add_value(
            value_type(output),
            ValueOrigin::NodeOutput {
                node,
                output_ordinal: checked_ordinal(
                    "PersistentGroupingHash output",
                    child.output.len(),
                )?,
            },
        )?;
        let values: Box<[_]> = child.output.iter().copied().chain([output_key]).collect();
        self.fragment_mut().add_row_widening(
            node,
            child.node,
            values.clone(),
            NodeKind::PersistentGroupingHash {
                key_inputs,
                output_key,
                algorithm: hash.algorithm,
            },
        )?;
        let mut names = child.display_names.into_vec();
        names.push(output.name.clone());
        insert_output_column(
            "PersistentGroupingHash",
            prefix.len(),
            output,
            output_key,
            &mut child.columns,
        )?;
        Ok(LoweredNode {
            node,
            output: values,
            display_names: names.into_boxed_slice(),
            ..child
        })
    }

    fn lower_project(
        &mut self,
        plan: &PhysicalPlanNode,
        items: &[crate::analysis::ProjectItem],
    ) -> Result<LoweredNode, ContractLoweringError> {
        expect_children(plan, 1)?;
        if items.len() != plan.output_columns.len() {
            return Err(ContractLoweringError::ArityMismatch {
                context: "Project output",
                expected: plan.output_columns.len(),
                actual: items.len(),
            });
        }
        let child = self.lower_node_with_parent_projection(&plan.children[0], true)?;
        self.append_project(child, items, &plan.output_columns)
    }

    fn append_project(
        &mut self,
        child: LoweredNode,
        items: &[crate::analysis::ProjectItem],
        output_columns: &[OutputColumn],
    ) -> Result<LoweredNode, ContractLoweringError> {
        let node = self.fragment_mut().reserve_node_id()?;
        let mut expressions = Vec::with_capacity(items.len());
        let mut output = Vec::with_capacity(items.len());
        let mut columns = BTreeMap::new();

        for (ordinal, (item, column)) in items.iter().zip(output_columns).enumerate() {
            if item.output_column_id != column.column_id {
                return Err(ContractLoweringError::OutputColumnMismatch {
                    node: "Project",
                    ordinal,
                    detail: format!(
                        "item column {} differs from output column {}",
                        item.output_column_id, column.column_id
                    ),
                });
            }
            // The column a projection publishes may admit null the expression
            // filling it never writes, the way every other column of the plan
            // may. It may not admit less.
            let expected = value_type(column);
            let actual = expression_type(&item.expr);
            if actual.data_type() != expected.data_type()
                || (actual.nullable() && !expected.nullable())
            {
                return Err(ContractLoweringError::ExpressionTypeMismatch {
                    context: format!("Project output {ordinal}"),
                    expected,
                    actual,
                });
            }

            let expression = self.lower_expression(node, &item.expr, &child.columns)?;
            let expression_root = self.root_definition(
                node,
                expression,
                EvaluationDemand::Value,
                RootScope::Port(0),
            )?;
            let value = match identity_column_ref(&item.expr) {
                Some(column_id) => child
                    .columns
                    .get(&column_id)
                    .copied()
                    .ok_or(ContractLoweringError::UnknownColumnReference(column_id))?,
                None => {
                    let actual = self.expression_value_type(node, expression)?;
                    let ty = self.projected_value_type(value_type(column), actual)?;
                    self.fragment_mut().add_value(
                        ty,
                        ValueOrigin::Expr {
                            node,
                            root: expression_root,
                        },
                    )?
                }
            };
            match columns.insert(column.column_id, value) {
                Some(previous) if previous != value => {
                    return Err(ContractLoweringError::DuplicateColumnDefinition {
                        node: "Project",
                        column: column.column_id,
                    });
                }
                _ => {}
            }
            expressions.push((expression_root, value));
            output.push(value);
        }

        self.record_state_projection(node, &child, &expressions)?;
        self.fragment_mut().add_project(
            node,
            child.node,
            expressions.into_boxed_slice(),
            output.clone().into_boxed_slice(),
        )?;
        let properties = self
            .fragment_mut()
            .node_output_properties(node)
            .expect("the projection was just inserted")
            .clone();
        Ok(LoweredNode {
            fragment: self.current_fragment,
            node,
            output: output.into_boxed_slice(),
            columns,
            properties,
            display_names: items
                .iter()
                .map(|item| item.output_name.clone())
                .collect::<Vec<_>>()
                .into_boxed_slice(),
        })
    }

    fn lower_limit(
        &mut self,
        plan: &PhysicalPlanNode,
        limit: &crate::planner::payload::PlanLimitNode,
    ) -> Result<LoweredNode, ContractLoweringError> {
        expect_children(plan, 1)?;
        require_passthrough_shape("Limit", &plan.output_columns, &plan.children[0])?;
        let offset = limit
            .offset
            .map(|value| non_negative_row_count("Limit offset", value))
            .transpose()?
            .unwrap_or(0);
        if limit.with_ties {
            return Err(ContractLoweringError::UnsupportedTopNShape {
                detail: "a limit with ties has no ordering to compare peers",
            });
        }
        let requires_order = limit.requires_order;
        let limit = limit
            .limit
            .map(|value| non_negative_row_count("Limit limit", value))
            .transpose()?;
        if limit.is_none() && offset == 0 {
            return Err(ContractLoweringError::InvalidRowCount {
                context: "Limit",
                value: 0,
                detail: "node has neither a limit nor an offset",
            });
        }
        let child_plan = &plan.children[0];
        if let PhysicalPlanKind::Redistribute(redistribute) = &child_plan.kind
            && matches!(redistribute.mode, RedistributeMode::Gather)
        {
            self.begin_lower_node(child_plan)?;
            let input = redistribute_input(child_plan, redistribute)?;
            let (child, phase) = if let PhysicalPlanKind::CTEConsume(consume) = &input.kind {
                let layout = self.redistribute_layout(redistribute, None)?;
                (
                    self.lower_fused_cte_consume(input, consume, layout)?,
                    LimitPhase::Single,
                )
            } else {
                let source = self.lower_exchange_source(input, "Redistribute")?;
                self.redistribute_layout(redistribute, None)?;
                self.append_limit_gather(
                    source,
                    &child_plan.output_columns,
                    limit,
                    offset,
                    requires_order,
                )?
            };
            self.finish_lower_node(child_plan, &child)?;
            return self.append_limit(child, limit, offset, phase);
        }
        let child = self.lower_node(child_plan)?;
        let (child, phase) = if child.properties.distribution == Distribution::Singleton
            && child.properties.row_multiplicity == RowMultiplicity::SingleCopy
        {
            (child, LimitPhase::Single)
        } else {
            self.current_fragment = self.allocate_fragment()?;
            self.append_limit_gather(child, &plan.output_columns, limit, offset, requires_order)?
        };
        self.append_limit(child, limit, offset, phase)
    }

    fn append_limit_gather(
        &mut self,
        mut source: LoweredNode,
        output_columns: &[OutputColumn],
        limit: Option<u64>,
        offset: u64,
        requires_order: bool,
    ) -> Result<(LoweredNode, LimitPhase), ContractLoweringError> {
        let bound = limit
            .filter(|limit| *limit > 0)
            .and_then(|limit| limit.checked_add(offset));
        let phase = if let Some(bound) = bound
            && source.properties.row_multiplicity == RowMultiplicity::SingleCopy
            && !requires_order
            && self.relational_delivery()
                == novarocks_physical_plan::DeliveryRequirement::DemandDriven
            && !self.completions.contains_key(&source.fragment)
        {
            // append_exchange closes this source fragment with its sole root
            // stream. A fused CTE read uses the multicast path instead.
            let sequence = LimitSequenceId::new(self.next_limit_sequence);
            self.next_limit_sequence = self.next_limit_sequence.checked_add(1).ok_or(
                ContractLoweringError::IdentitySpaceExhausted("Limit sequence"),
            )?;
            source = self.append_limit(source, Some(bound), 0, LimitPhase::Partial { sequence })?;
            LimitPhase::Final { sequence }
        } else {
            LimitPhase::Single
        };
        let receiver = self.append_exchange(source, output_columns, ExchangeLayout::Gather)?;
        Ok((receiver, phase))
    }

    fn append_limit(
        &mut self,
        child: LoweredNode,
        limit: Option<u64>,
        offset: u64,
        phase: LimitPhase,
    ) -> Result<LoweredNode, ContractLoweringError> {
        self.work.step()?;
        let fragment = self
            .fragments
            .get_mut(&child.fragment)
            .expect("the limit input belongs to an allocated fragment");
        let node = fragment.reserve_node_id()?;
        fragment.add_limit(node, child.node, limit, offset, phase)?;
        let properties = fragment
            .node_output_properties(node)
            .expect("the limit was just inserted")
            .clone();
        Ok(LoweredNode {
            fragment: child.fragment,
            node,
            output: child.output,
            columns: child.columns,
            properties,
            display_names: child.display_names,
        })
    }

    fn lower_sort(
        &mut self,
        plan: &PhysicalPlanNode,
        sort: &crate::planner::payload::PlanSortNode,
    ) -> Result<LoweredNode, ContractLoweringError> {
        expect_children(plan, 1)?;
        // A sort reorders rows; it does not choose columns. Its payload lists
        // the columns the statement reads above it, which can be fewer than
        // the node carries -- a helper expression materialized below it for
        // the sort's own keys is not published upward -- so the payload has
        // to name a subsequence of what arrives, and what leaves is what
        // arrived.
        require_published_subsequence("Sort", &plan.output_columns, &sort.output_columns)?;
        require_passthrough_shape("Sort", &plan.output_columns, &plan.children[0])?;
        let partitioned = !sort.analytic_partition_by.is_empty();
        if sort.items.is_empty() && !partitioned {
            return Err(ContractLoweringError::EmptyOrdering { node: "Sort" });
        }
        if !partitioned && (sort.partition_limit.is_some() || sort.topn_type.is_some()) {
            return Err(ContractLoweringError::UnsupportedSortMode {
                detail: "a per-partition limit belongs to a sort that partitions",
            });
        }
        let offset = sort
            .offset
            .map(|value| non_negative_row_count("Sort offset", value))
            .transpose()?
            .unwrap_or(0);
        if !partitioned {
            return self.lower_global_sort(plan, sort, offset);
        }
        // A sort that partitions runs where the rows already are -- the
        // planner shuffled them by the partition keys.
        let child = self.lower_node(&plan.children[0])?;
        self.append_sort(child, sort, SortMode::Global, 0, offset)
    }

    /// Orders one complete relation. The lanes of every producing instance sort
    /// their own rows, each instance merges its lanes, and an ordered gather
    /// merges the instances. A relation that already stands in one ordered
    /// stream is only completed, never spread again.
    ///
    // Design: ADR-0475 (docs/adr/ADR-0475-merge-ordered-lanes-inside-each-task.md)
    fn lower_global_sort(
        &mut self,
        plan: &PhysicalPlanNode,
        sort: &crate::planner::payload::PlanSortNode,
        offset: u64,
    ) -> Result<LoweredNode, ContractLoweringError> {
        let input = &plan.children[0];
        let (mut source, destination) = self.lower_ordered_input(input)?;
        let elsewhere = destination.is_some();
        let singleton = is_singleton(&source);
        if singleton && !elsewhere {
            let prefix = self.ordered_prefix(&source, &sort.items)?;
            if prefix == sort.items.len() {
                return self.append_offset(source, offset);
            }
            if prefix > 0 {
                let prefix = checked_ordinal("Sort prefix", prefix)?;
                return self.append_sort(source, sort, SortMode::Global, prefix, offset);
            }
        }
        let crosses = !singleton || elsewhere;
        // An ordered edge has one exclusive reader that may stop early.
        let parallel = sort.distributed
            && source.properties.row_multiplicity == RowMultiplicity::SingleCopy
            && (!crosses || self.can_send_in_order(&source));
        if !parallel {
            if crosses {
                self.enter_destination(destination)?;
                source =
                    self.append_exchange(source, &plan.output_columns, ExchangeLayout::Gather)?;
            }
            return self.append_sort(source, sort, SortMode::Global, 0, offset);
        }
        source = self.widen_to_lanes(source, &input.stats)?;
        source = self.append_sort(source, sort, SortMode::Lanes, 0, 0)?;
        self.annotate_window_input(&source, &plan.stats, None)?;
        source = self.merge_lanes(source, None, &plan.stats)?;
        if crosses {
            self.enter_destination(destination)?;
            source =
                self.append_exchange(source, &plan.output_columns, ExchangeLayout::OrderedGather)?;
        }
        self.append_offset(source, offset)
    }

    /// Lowers the input of a node that may order it in a fragment of its own.
    /// The second value names the fragment that waits for that input.
    fn lower_ordered_input(
        &mut self,
        input: &PhysicalPlanNode,
    ) -> Result<(LoweredNode, Option<FragmentId>), ContractLoweringError> {
        // An already populated destination may own another join/set input.
        // In that case the sender cannot close this fragment under its sibling.
        let destination = self.current_fragment;
        let has_other_input = self.fragment_mut().construction_nodes().next().is_some();
        let separate = has_other_input && !self.is_singleton_source(input)?;
        if separate {
            self.current_fragment = self.allocate_fragment()?;
        }
        let source = self.lower_node(input)?;
        Ok((source, separate.then_some(destination)))
    }

    fn enter_destination(
        &mut self,
        destination: Option<FragmentId>,
    ) -> Result<(), ContractLoweringError> {
        self.current_fragment = match destination {
            Some(destination) => destination,
            None => self.allocate_fragment()?,
        };
        Ok(())
    }

    /// Whether lowering `plan` leaves one instance in the fragment that reads
    /// it, so a sibling input can stay in the same fragment.
    fn is_singleton_source(
        &mut self,
        plan: &PhysicalPlanNode,
    ) -> Result<bool, ContractLoweringError> {
        let mut node = plan;
        loop {
            self.work.step()?;
            match &node.kind {
                PhysicalPlanKind::Redistribute(exchange) => {
                    return Ok(matches!(exchange.mode, RedistributeMode::Gather));
                }
                PhysicalPlanKind::Sort(sort) if sort.analytic_partition_by.is_empty() => {
                    return Ok(true);
                }
                PhysicalPlanKind::TopN(topn) if topn.phase == SqlTopNPhase::Final => {
                    return Ok(true);
                }
                _ => {}
            }
            let [child] = node.children.as_slice() else {
                return self.is_set_op_singleton_source(node);
            };
            node = child;
        }
    }

    fn can_send_in_order(&self, source: &LoweredNode) -> bool {
        self.relational_delivery() == novarocks_physical_plan::DeliveryRequirement::DemandDriven
            && !self.completions.contains_key(&source.fragment)
    }

    /// The number of leading keys that the one stream of `source` already
    /// satisfies.
    fn ordered_prefix(
        &mut self,
        source: &LoweredNode,
        items: &[crate::analysis::SortItem],
    ) -> Result<usize, ContractLoweringError> {
        if source.properties.local != novarocks_physical_plan::LocalLayout::Single {
            return Ok(0);
        }
        let mut prefix = 0;
        for (actual, item) in source.properties.ordering.iter().zip(items) {
            self.work.step()?;
            let value = identity_column_ref(&item.expr).and_then(|id| source.columns.get(&id));
            if value != Some(&actual.value)
                || (actual.direction == SortDirection::Ascending) != item.asc
                || (actual.null_ordering == NullOrdering::First) != item.nulls_first
            {
                break;
            }
            prefix += 1;
        }
        Ok(prefix)
    }

    /// Hands whole batches of one stream to every lane of the Task. An input
    /// that already runs on several lanes stays where it is.
    fn widen_to_lanes(
        &mut self,
        source: LoweredNode,
        stats: &crate::planner::physical::PhysicalPlanStats,
    ) -> Result<LoweredNode, ContractLoweringError> {
        if source.properties.local != novarocks_physical_plan::LocalLayout::Single {
            return Ok(source);
        }
        self.append_local_exchange(
            source,
            novarocks_physical_plan::LocalExchange::BatchesToLanes,
            stats,
            None,
        )
    }

    /// Merges ordered lanes into the one ordered stream of this instance.
    fn merge_lanes(
        &mut self,
        source: LoweredNode,
        limit: Option<std::num::NonZeroU64>,
        stats: &crate::planner::physical::PhysicalPlanStats,
    ) -> Result<LoweredNode, ContractLoweringError> {
        if source.properties.local == novarocks_physical_plan::LocalLayout::Single {
            return Ok(source);
        }
        let keys = source.properties.ordering.clone();
        self.append_local_exchange(
            source,
            novarocks_physical_plan::LocalExchange::MergeLanes { keys, limit },
            stats,
            None,
        )
    }

    fn append_local_exchange(
        &mut self,
        mut source: LoweredNode,
        action: novarocks_physical_plan::LocalExchange,
        stats: &crate::planner::physical::PhysicalPlanStats,
        cost: Option<&crate::planner::physical::PlannerCostEstimate>,
    ) -> Result<LoweredNode, ContractLoweringError> {
        let node = self.fragment_mut().reserve_node_id()?;
        self.fragment_mut()
            .add_local_exchange(node, source.node, action)?;
        source.node = node;
        source.properties = self
            .fragment_mut()
            .node_output_properties(node)
            .expect("inserted local exchange")
            .clone();
        self.annotate_window_input(&source, stats, cost)?;
        Ok(source)
    }

    fn append_offset(
        &mut self,
        source: LoweredNode,
        offset: u64,
    ) -> Result<LoweredNode, ContractLoweringError> {
        if offset == 0 {
            return Ok(source);
        }
        self.append_limit(source, None, offset, LimitPhase::Single)
    }

    fn append_sort(
        &mut self,
        child: LoweredNode,
        sort: &crate::planner::payload::PlanSortNode,
        unpartitioned: SortMode,
        known_prefix: u32,
        offset: u64,
    ) -> Result<LoweredNode, ContractLoweringError> {
        // The first |P| items are Q in physical order, including direction and
        // null placement. The consuming window separately retains P and O.
        let count = sort.analytic_partition_by.len();
        let (leading, within_partition) = sort.items.split_at_checked(count).ok_or(
            ContractLoweringError::UnsupportedSortMode {
                detail: "analytic sort has fewer physical keys than partition keys",
            },
        )?;
        let node = self.fragment_mut().reserve_node_id()?;
        let order_by = self
            .lower_ordering(node, within_partition, &child.columns)?
            .expressions;
        let partition_by = self
            .lower_ordering(node, leading, &child.columns)?
            .expressions;
        let partitioned = count != 0 || known_prefix != 0;
        let mode = match (partitioned, sort.partition_limit) {
            (false, _) => unpartitioned,
            (true, None) => SortMode::Analytic {
                partition_by,
                known_prefix,
            },
            (true, Some(limit)) => SortMode::PartitionTopN {
                partition_by,
                limit: u64::try_from(limit)
                    .map_err(|_| ContractLoweringError::RowCountOverflow { node: "Sort" })?,
                kind: match sort.topn_type {
                    None | Some(crate::common::SqlTopNType::RowNumber) => {
                        PartitionTopNType::RowNumber
                    }
                    Some(crate::common::SqlTopNType::Rank) => PartitionTopNType::Rank,
                    Some(crate::common::SqlTopNType::DenseRank) => PartitionTopNType::DenseRank,
                },
            },
        };
        self.fragment_mut()
            .add_sort(node, child.node, order_by, mode)?;
        let properties = self
            .fragment_mut()
            .node_output_properties(node)
            .expect("the sort was just inserted")
            .clone();
        let sorted = LoweredNode {
            fragment: self.current_fragment,
            node,
            output: child.output,
            columns: child.columns,
            properties,
            display_names: child.display_names,
        };
        self.append_offset(sorted, offset)
    }

    fn lower_topn(
        &mut self,
        plan: &PhysicalPlanNode,
        topn: &crate::planner::physical::PhysicalTopNNode,
    ) -> Result<LoweredNode, ContractLoweringError> {
        expect_children(plan, 1)?;
        require_passthrough_shape("TopN", &plan.output_columns, &plan.children[0])?;
        if topn.items.is_empty() {
            return Err(ContractLoweringError::EmptyOrdering { node: "TopN" });
        }
        let limit = topn
            .limit
            .ok_or(ContractLoweringError::InvalidRowCount {
                context: "TopN limit",
                value: -1,
                detail: "TopN has no finite limit",
            })
            .and_then(|value| non_negative_row_count("TopN limit", value))?;
        let offset = non_negative_row_count("TopN offset", topn.offset.unwrap_or(0))?;
        let prefix = limit
            .checked_add(offset)
            .ok_or(ContractLoweringError::RowCountOverflow { node: "TopN" })?;
        let window = TopNWindow {
            limit,
            offset,
            with_ties: topn.with_ties,
        };
        if topn.phase != SqlTopNPhase::Final {
            if offset != 0 {
                return Err(ContractLoweringError::UnsupportedTopNShape {
                    detail: "partial TopN carries an offset",
                });
            }
            if topn.phase == SqlTopNPhase::Partial && self.pending_topn.is_none() {
                return Err(ContractLoweringError::UnsupportedTopNShape {
                    detail: "partial TopN has no enclosing final TopN",
                });
            }
            let child = self.lower_node(&plan.children[0])?;
            if topn.phase == SqlTopNPhase::Partial {
                // A paired sender is consumed directly by its final request.
                // Only a reduction of grouped states can occur further down.
                if !self.requires_grouped_topn(&child, ContractTopNPhase::Partial)?
                    || topn.with_ties
                    || !topn.is_split
                {
                    return Err(ContractLoweringError::UnsupportedTopNShape {
                        detail: "an unpaired partial TopN must reduce grouped states",
                    });
                }
                self.pending_topn = Some(true);
                let node = self.fragment_mut().reserve_node_id()?;
                let order = self.lower_ordering(node, &topn.items, &child.columns)?;
                return self.append_grouped_topn(
                    node,
                    child,
                    order.expressions,
                    limit,
                    0,
                    ContractTopNPhase::Partial,
                );
            }
            // A derived reduction only has to keep every row that the request
            // above it can still return.
            return self.append_candidates(
                child,
                &topn.items,
                window,
                topn.allow_split,
                &plan.children[0].stats,
            );
        }

        let child = &plan.children[0];
        let (input, sender) = match &child.kind {
            PhysicalPlanKind::TopN(partial)
                if partial.phase == SqlTopNPhase::Partial && !partial.is_split =>
            {
                self.begin_lower_node(child)?;
                expect_children(child, 1)?;
                require_passthrough_shape("TopN", &child.output_columns, &child.children[0])?;
                self.check_topn_sender(topn, partial, prefix)?;
                (&child.children[0], Some(child))
            }
            _ => (child, None),
        };
        // A dedicated Gather may be removed, never a hash repartition, a
        // grouping boundary, or an independently ordered inner request.
        let (input, gather) = if let PhysicalPlanKind::Redistribute(redistribute) = &input.kind
            && matches!(redistribute.mode, RedistributeMode::Gather)
        {
            self.begin_lower_node(input)?;
            let before = redistribute_input(input, redistribute)?;
            self.redistribute_layout(redistribute, None)?;
            (before, Some(input))
        } else {
            (input, None)
        };
        if let PhysicalPlanKind::CTEConsume(consume) = &input.kind {
            if topn.is_split || sender.is_some() {
                return Err(ContractLoweringError::UnsupportedTopNShape {
                    detail: "a direct CTE consumer cannot be an ordered sender",
                });
            }
            let source = self.lower_fused_cte_consume(input, consume, ExchangeLayout::Gather)?;
            if let Some(gather) = gather {
                self.finish_lower_node(gather, &source)?;
            } else {
                self.annotate_node(input, &source)?;
            }
            return self.select_from_singleton(source, topn, window, prefix, plan);
        }

        let outer = self.pending_topn.replace(false);
        let lowered = self.lower_ordered_input(input);
        let grouped = std::mem::replace(&mut self.pending_topn, outer) == Some(true);
        let (mut source, destination) = lowered?;
        if topn.is_split != sender.is_some() {
            return Err(ContractLoweringError::UnsupportedTopNShape {
                detail: "a split final TopN requires its direct sending partial",
            });
        }
        let singleton = is_singleton(&source);
        let filter_parent = matches!(&input.kind,
            PhysicalPlanKind::HashAggregate(aggregate) if !aggregate.topn_runtime_filter_builds.is_empty());
        if singleton && destination.is_none() && !filter_parent {
            if let Some(sender) = sender {
                self.record_runtime_filter_probes(sender, &source)?;
            }
            if let Some(gather) = gather {
                // A superseded gather does not charge a second transfer.
                self.record_runtime_filter_probes(gather, &source)?;
            }
            return if grouped {
                self.append_topn(source, &topn.items, window, ContractTopNPhase::Final)
            } else {
                self.select_from_singleton(source, topn, window, prefix, plan)
            };
        }

        // A row-count limit cannot decide where the boundary peer group ends.
        let crosses = !singleton || destination.is_some();
        let eligible = !topn.with_ties
            && topn.allow_split
            && source.properties.row_multiplicity == RowMultiplicity::SingleCopy
            && self.can_send_in_order(&source);
        let merge = eligible && limit > 0;
        let keep_sender = merge || sender.is_some();
        if keep_sender {
            source = self.append_candidates(
                source,
                &topn.items,
                TopNWindow {
                    limit: prefix,
                    offset: 0,
                    ..window
                },
                merge,
                &input.stats,
            )?;
            if let Some(sender) = sender {
                self.finish_lower_node(sender, &source)?;
            } else {
                self.annotate_window_input(&source, &plan.stats, None)?;
            }
        }
        if merge {
            source = self.merge_lanes(source, std::num::NonZeroU64::new(prefix), &plan.stats)?;
        }
        if crosses {
            self.enter_destination(destination)?;
            let layout = if merge {
                ExchangeLayout::OrderedGather
            } else {
                ExchangeLayout::Gather
            };
            source = self.append_exchange(source, &plan.output_columns, layout)?;
        }
        if let Some(gather) = gather {
            if merge || singleton {
                // A superseded gather does not charge a second transfer.
                self.record_runtime_filter_probes(gather, &source)?;
            } else {
                self.finish_lower_node(gather, &source)?;
            }
        }

        if eligible {
            let phase = if merge && crosses {
                LimitPhase::OrderedFinal
            } else {
                LimitPhase::Single
            };
            return self.append_limit(source, Some(limit), offset, phase);
        }
        let phase = if grouped || keep_sender {
            ContractTopNPhase::Final
        } else {
            ContractTopNPhase::Single
        };
        self.append_topn(source, &topn.items, window, phase)
    }

    /// Selects the final rows of a request whose input stands on one instance.
    fn select_from_singleton(
        &mut self,
        source: LoweredNode,
        topn: &crate::planner::physical::PhysicalTopNNode,
        window: TopNWindow,
        prefix: u64,
        plan: &PhysicalPlanNode,
    ) -> Result<LoweredNode, ContractLoweringError> {
        // A limit may stop its input early, and it cannot find the end of the
        // boundary peer group.
        let bounded = !window.with_ties
            && self.relational_delivery()
                == novarocks_physical_plan::DeliveryRequirement::DemandDriven;
        if bounded && self.ordered_prefix(&source, &topn.items)? == topn.items.len() {
            return self.append_limit(
                source,
                Some(window.limit),
                window.offset,
                LimitPhase::Single,
            );
        }
        let one_lane = source.properties.local == novarocks_physical_plan::LocalLayout::Single;
        if !bounded
            || !topn.allow_split
            || window.limit == 0
            || (one_lane && self.reads_complete_groups(&source))
        {
            return self.append_topn(source, &topn.items, window, ContractTopNPhase::Single);
        }
        let candidates = TopNWindow {
            limit: prefix,
            offset: 0,
            ..window
        };
        let source = self.append_candidates(
            source,
            &topn.items,
            candidates,
            true,
            &plan.children[0].stats,
        )?;
        self.annotate_window_input(&source, &plan.stats, None)?;
        let source = self.merge_lanes(source, std::num::NonZeroU64::new(prefix), &plan.stats)?;
        self.append_limit(
            source,
            Some(window.limit),
            window.offset,
            LimitPhase::Single,
        )
    }

    /// Reduces each lane to the rows that a later selection can still return.
    fn append_candidates(
        &mut self,
        mut source: LoweredNode,
        items: &[crate::analysis::SortItem],
        window: TopNWindow,
        parallel: bool,
        stats: &crate::planner::physical::PhysicalPlanStats,
    ) -> Result<LoweredNode, ContractLoweringError> {
        if window.with_ties {
            // Peers of the boundary row stay on one lane, as they did before
            // lanes could select on their own.
            if source.properties.local != novarocks_physical_plan::LocalLayout::Single {
                source = self.append_local_exchange(
                    source,
                    novarocks_physical_plan::LocalExchange::Gather,
                    stats,
                    None,
                )?;
            }
        } else if parallel && window.limit > 0 && !self.reads_complete_groups(&source) {
            source = self.widen_to_lanes(source, stats)?;
        }
        self.append_topn(source, items, window, ContractTopNPhase::Partial)
    }

    /// A threshold filter connects a complete aggregation to the TopN that
    /// reads it directly, so nothing may stand between them.
    fn reads_complete_groups(&self, source: &LoweredNode) -> bool {
        self.fragments
            .get(&source.fragment)
            .and_then(|fragment| fragment.construction_node(source.node))
            .is_some_and(|node| {
                matches!(
                    node.kind,
                    NodeKind::Aggregate {
                        grouping: AggregateGrouping::Complete,
                        ..
                    }
                )
            })
    }

    fn check_topn_sender(
        &mut self,
        request: &crate::planner::physical::PhysicalTopNNode,
        partial: &crate::planner::physical::PhysicalTopNNode,
        prefix: u64,
    ) -> Result<(), ContractLoweringError> {
        if !request.is_split
            || !request.allow_split
            || !partial.allow_split
            || partial.with_ties != request.with_ties
            || request.limit == Some(0)
            || partial.offset.unwrap_or(0) != 0
            || partial.limit.and_then(|k| u64::try_from(k).ok()) != Some(prefix)
            || partial.items.len() != request.items.len()
        {
            return Err(ContractLoweringError::UnsupportedTopNShape {
                detail: "sending partial TopN does not match the final window",
            });
        }
        for (sender, receiver) in partial.items.iter().zip(&request.items) {
            self.work.step()?;
            if sender.asc != receiver.asc
                || sender.nulls_first != receiver.nulls_first
                || !crate::analysis::expr_identity::typed_expr_semantically_eq(
                    &sender.expr,
                    &receiver.expr,
                    self.control,
                )
                .map_err(|error| typed_expression_error("TopN key", error))?
            {
                return Err(ContractLoweringError::UnsupportedTopNShape {
                    detail: "sending partial TopN does not match the final ordering",
                });
            }
        }
        Ok(())
    }

    fn append_topn(
        &mut self,
        child: LoweredNode,
        items: &[crate::analysis::SortItem],
        window: TopNWindow,
        phase: ContractTopNPhase,
    ) -> Result<LoweredNode, ContractLoweringError> {
        let node = self.fragment_mut().reserve_node_id()?;
        let LoweredOrdering {
            expressions: order_by,
            ..
        } = self.lower_ordering(node, items, &child.columns)?;
        if self.requires_grouped_topn(&child, phase)? {
            return Err(ContractLoweringError::UnsupportedTopNShape {
                detail: "a row budget cannot reduce incomplete aggregate states",
            });
        }
        let fragment = self.fragment_mut();
        let TopNWindow {
            limit,
            offset,
            with_ties,
        } = window;
        if with_ties {
            fragment.add_top_n_with_ties(node, child.node, order_by, limit, offset, phase)?;
        } else {
            fragment.add_top_n(node, child.node, order_by, limit, offset, phase)?;
        }
        let properties = self
            .fragment_mut()
            .node_output_properties(node)
            .expect("the top-n was just inserted")
            .clone();
        Ok(LoweredNode {
            fragment: self.current_fragment,
            node,
            output: child.output,
            columns: child.columns,
            properties,
            display_names: child.display_names,
        })
    }

    fn lower_assertion(
        &mut self,
        plan: &PhysicalPlanNode,
        assertion: &crate::planner::payload::PlanAssertOneRowNode,
    ) -> Result<LoweredNode, ContractLoweringError> {
        expect_children(plan, 1)?;
        require_output_shape(
            "AssertOneRow",
            &plan.output_columns,
            &plan.children[0].output_columns,
        )?;
        let child = if let Some(applies) = assertion.applicability_column_id {
            let destination = self.current_fragment;
            self.current_fragment = self.allocate_fragment()?;
            let source = self.lower_node(&plan.children[0])?;
            self.current_fragment = destination;
            let mut scheme = self.allocate_hash_scheme()?;
            scheme.definition.algorithm =
                novarocks_scalar_types::PartitionHashAlgorithm::HierarchicalV1;
            scheme.count.admissible = PartitionCountDomain {
                min: 1,
                max: novarocks_physical_plan::MAX_PARTITION_COUNT,
                requires_power_of_two: false,
            };
            let stage_bytes = destination.get().to_be_bytes();
            scheme.space = PartitionSpaceId::try_new(partition_identity_digest(
                b"novarocks.uea5.partition-space.v1",
                self.plan_version,
                &[b"sql-conditional-key-hierarchical-v1", &stage_bytes],
            ))
            .map_err(|error| invalid_write(error.to_string()))?;
            scheme.count.id = PartitionCountParameterId::try_new(partition_identity_digest(
                b"novarocks.uea5.partition-count.v1",
                self.plan_version,
                &[b"sql-conditional-key-hierarchical-v1", &stage_bytes],
            ))
            .map_err(|error| invalid_write(error.to_string()))?;
            self.write_stage_placements.insert(
                destination,
                novarocks_physical_plan::StagePlacementPolicy::Spread {
                    max_instances: None,
                },
            );
            self.append_exchange(
                source,
                &plan.children[0].output_columns,
                ExchangeLayout::ConditionalKey {
                    applies,
                    keys: assertion
                        .partition_keys
                        .as_ref()
                        .unwrap_or(&assertion.group_key_column_ids)
                        .clone()
                        .into_boxed_slice(),
                    scheme,
                },
            )?
        } else {
            self.lower_node(&plan.children[0])?
        };
        require_single_copy_input("AssertOneRow", &child.properties)?;
        let spec = if let Some(max_depth) = assertion.recursion_probe_depth {
            require_singleton_input("RecursionProbe", &child.properties)?;
            RowCountAssertionSpec::RecursionProbe { max_depth }
        } else if assertion.group_key_column_ids.is_empty() {
            require_singleton_input("AssertOneRow", &child.properties)?;
            if !assertion.group_key_labels.is_empty()
                || assertion.keyed_message_prefix.is_some()
                || assertion.applicability_column_id.is_some()
                || assertion.declared_violation.is_some()
            {
                return Err(ContractLoweringError::InvalidAssertion {
                    detail: "global assertion carries keyed labels, message, applicability, or violation",
                });
            }
            let desired = assertion
                .desired_num_rows
                .ok_or(ContractLoweringError::InvalidAssertion {
                    detail: "global assertion has no desired row count",
                })
                .and_then(|value| non_negative_row_count("assertion desired rows", value))?;
            if assertion.subquery_text.is_empty() {
                return Err(ContractLoweringError::InvalidAssertion {
                    detail: "global assertion subject is empty",
                });
            }
            RowCountAssertionSpec::Global {
                subject: assertion.subquery_text.clone().into_boxed_str(),
                desired_rows: desired,
                comparison: lower_row_count_assertion(assertion.assertion),
            }
        } else {
            if assertion.assertion != crate::planner::payload::PlanRowCountAssertion::Le
                || assertion.desired_num_rows != Some(1)
            {
                return Err(ContractLoweringError::InvalidAssertion {
                    detail: "keyed assertion is not exactly per-key at-most-one",
                });
            }
            if assertion.group_key_labels.len() != assertion.group_key_column_ids.len() {
                return Err(ContractLoweringError::InvalidAssertion {
                    detail: "keyed assertion key and label arities differ",
                });
            }
            if assertion.group_key_labels.iter().any(String::is_empty) {
                return Err(ContractLoweringError::InvalidAssertion {
                    detail: "keyed assertion contains an empty key label",
                });
            }
            let message = assertion
                .keyed_message_prefix
                .as_deref()
                .filter(|message| !message.is_empty())
                .ok_or(ContractLoweringError::InvalidAssertion {
                    detail: "keyed assertion message is empty",
                })?;
            let keys = assertion
                .group_key_column_ids
                .iter()
                .map(|column| {
                    child
                        .columns
                        .get(column)
                        .copied()
                        .ok_or(ContractLoweringError::UnknownColumnReference(*column))
                })
                .collect::<Result<Vec<_>, _>>()?
                .into_boxed_slice();
            let applicability = match assertion.applicability_column_id {
                None => novarocks_physical_plan::AssertionApplicability::AllRows,
                Some(column) => {
                    let value = child
                        .columns
                        .get(&column)
                        .copied()
                        .ok_or(ContractLoweringError::UnknownColumnReference(column))?;
                    if self.value_declared_type(value)?.data_type() != &DataType::Boolean {
                        return Err(ContractLoweringError::InvalidAssertion {
                            detail: "keyed assertion applicability is not Boolean",
                        });
                    }
                    novarocks_physical_plan::AssertionApplicability::WhenTrue(value)
                }
            };
            RowCountAssertionSpec::PerKeyAtMostOne {
                applicability,
                declared_violation: assertion.declared_violation,
                keys,
                labels: assertion
                    .group_key_labels
                    .iter()
                    .map(|label| label.clone().into_boxed_str())
                    .collect::<Vec<_>>()
                    .into_boxed_slice(),
                message: message.into(),
            }
        };
        let node = self.fragment_mut().reserve_node_id()?;
        self.fragment_mut()
            .add_assert_one_row(node, child.node, spec)?;
        Ok(LoweredNode {
            fragment: self.current_fragment,
            node,
            output: child.output,
            columns: child.columns,
            properties: child.properties,
            display_names: child.display_names,
        })
    }

    /// Give independently nullifiable grouping columns their own value identity
    /// when an identity projection shares their input with another column.
    /// Repeat replaces values, so sharing one value across distinct grouping
    /// domains would also null an original aggregate input or another key.
    fn materialize_repeat_input_identities(
        &mut self,
        child: LoweredNode,
        input_columns: &[OutputColumn],
        nullable_columns: &BTreeSet<ColumnId>,
    ) -> Result<LoweredNode, ContractLoweringError> {
        if input_columns.len() != child.output.len() {
            return Err(ContractLoweringError::ArityMismatch {
                context: "Repeat input",
                expected: input_columns.len(),
                actual: child.output.len(),
            });
        }
        let mut value_columns = BTreeMap::<ValueId, BTreeSet<ColumnId>>::new();
        for (value, column) in child.output.iter().zip(input_columns) {
            value_columns
                .entry(*value)
                .or_default()
                .insert(column.column_id);
        }
        let independent_columns = child
            .output
            .iter()
            .zip(input_columns)
            .filter(|(value, column)| {
                nullable_columns.contains(&column.column_id) && value_columns[*value].len() > 1
            })
            .map(|(_, column)| column.column_id)
            .collect::<BTreeSet<_>>();
        if independent_columns.is_empty() {
            return Ok(child);
        }

        let node = self.fragment_mut().reserve_node_id()?;
        let mut expressions = Vec::with_capacity(child.output.len());
        let mut output = Vec::with_capacity(child.output.len());
        let mut columns = child.columns.clone();
        let mut materialized = BTreeMap::new();
        for (source, column) in child.output.iter().zip(input_columns) {
            let (root, value) =
                if let Some(&(definition, value)) = materialized.get(&column.column_id) {
                    let root = self.root_definition(
                        node,
                        definition,
                        EvaluationDemand::Value,
                        RootScope::Port(0),
                    )?;
                    (root, value)
                } else {
                    let ty = self.value_declared_type(*source)?;
                    let expression = self.add_unscoped_expression(
                        node,
                        ty.clone(),
                        ContractExprKind::input(*source),
                    )?;
                    let root = self.root_definition(
                        node,
                        expression,
                        EvaluationDemand::Value,
                        RootScope::Port(0),
                    )?;
                    let value = if independent_columns.contains(&column.column_id) {
                        self.fragment_mut()
                            .add_value(ty, ValueOrigin::Expr { node, root })?
                    } else {
                        *source
                    };
                    materialized.insert(column.column_id, (expression, value));
                    (root, value)
                };
            columns.insert(column.column_id, value);
            expressions.push((root, value));
            output.push(value);
        }
        self.record_state_projection(node, &child, &expressions)?;
        self.fragment_mut().add_project(
            node,
            child.node,
            expressions.into_boxed_slice(),
            output.clone().into_boxed_slice(),
        )?;
        let properties = self
            .fragment_mut()
            .node_output_properties(node)
            .expect("the projection was just inserted")
            .clone();
        Ok(LoweredNode {
            fragment: child.fragment,
            node,
            output: output.into_boxed_slice(),
            columns,
            properties,
            display_names: child.display_names,
        })
    }

    fn lower_repeat(
        &mut self,
        plan: &PhysicalPlanNode,
        repeat: &crate::planner::payload::PlanRepeatNode,
    ) -> Result<LoweredNode, ContractLoweringError> {
        expect_children(plan, 1)?;
        if repeat.repeat_column_ref_ids.is_empty() {
            return Err(ContractLoweringError::InvalidRepeat {
                detail: "Repeat has no grouping set".to_string(),
            });
        }
        if repeat.all_rollup_column_ids.len() != repeat.all_rollup_columns.len()
            || repeat.grouping_fn_args.len() != repeat.grouping_fn_arg_ids.len()
            || repeat.grouping_fn_args.len() != repeat.grouping_fn_ids.len()
        {
            return Err(ContractLoweringError::InvalidRepeat {
                detail: "display and identity metadata have different arity".to_string(),
            });
        }

        let nullable_columns = repeat
            .all_rollup_column_ids
            .iter()
            .copied()
            .filter(|column| {
                repeat
                    .repeat_column_ref_ids
                    .iter()
                    .any(|set| !set.contains(column))
            })
            .collect::<BTreeSet<_>>();
        let child = self.lower_node(&plan.children[0])?;
        let child = self.materialize_repeat_input_identities(
            child,
            &plan.children[0].output_columns,
            &nullable_columns,
        )?;
        let mut grouping_sets = Vec::with_capacity(repeat.repeat_column_ref_ids.len());
        for (set_ordinal, set) in repeat.repeat_column_ref_ids.iter().enumerate() {
            let mut seen = std::collections::BTreeSet::new();
            let mut values = Vec::with_capacity(set.len());
            for column in set {
                if !repeat.all_rollup_column_ids.contains(column) || !seen.insert(*column) {
                    return Err(ContractLoweringError::InvalidRepeat {
                        detail: format!(
                            "grouping set {set_ordinal} is not an exact subset of the rollup keys"
                        ),
                    });
                }
                values.push(
                    child
                        .columns
                        .get(column)
                        .copied()
                        .ok_or(ContractLoweringError::UnknownColumnReference(*column))?,
                );
            }
            grouping_sets.push(values.into_boxed_slice());
        }

        let expected_output_len = child
            .output
            .len()
            .checked_add(repeat.grouping_fn_ids.len())
            .ok_or_else(|| ContractLoweringError::InvalidRepeat {
                detail: "output arity overflowed".to_string(),
            })?;
        if plan.output_columns.len() != expected_output_len {
            return Err(ContractLoweringError::ArityMismatch {
                context: "Repeat output",
                expected: expected_output_len,
                actual: plan.output_columns.len(),
            });
        }
        let node = self.fragment_mut().reserve_node_id()?;
        let mut grouping_values = Vec::with_capacity(nullable_columns.len());
        let mut grouping_replacements = BTreeMap::new();
        let mut output = Vec::with_capacity(expected_output_len);
        let mut columns = child.columns.clone();
        for (ordinal, (input, output_column)) in
            child.output.iter().zip(&plan.output_columns).enumerate()
        {
            let child_column = &plan.children[0].output_columns[ordinal];
            if child_column.column_id != output_column.column_id
                || child_column.value_type.data_type() != output_column.value_type.data_type()
            {
                return Err(ContractLoweringError::OutputColumnMismatch {
                    node: "Repeat",
                    ordinal,
                    detail: "child occurrence identity or type changed".to_string(),
                });
            }
            let value = if nullable_columns.contains(&output_column.column_id) {
                if !output_column.value_type.nullable() {
                    return Err(ContractLoweringError::OutputColumnMismatch {
                        node: "Repeat",
                        ordinal,
                        detail: "nullable grouping output is declared non-null".to_string(),
                    });
                }
                let value = if let Some(value) = grouping_replacements.get(input) {
                    *value
                } else {
                    let value = self.fragment_mut().add_value(
                        value_type(output_column),
                        ValueOrigin::NullExtended { node, of: *input },
                    )?;
                    grouping_replacements.insert(*input, value);
                    grouping_values.push((*input, value));
                    value
                };
                columns.insert(output_column.column_id, value);
                value
            } else {
                if child_column.value_type.nullable() != output_column.value_type.nullable() {
                    return Err(ContractLoweringError::OutputColumnMismatch {
                        node: "Repeat",
                        ordinal,
                        detail: "non-grouping passthrough nullability changed".to_string(),
                    });
                }
                *input
            };
            output.push(value);
        }

        let mut grouping_outputs = Vec::with_capacity(repeat.grouping_fn_ids.len());
        for (index, (((function_name, display_args), argument_ids), (output_name, output_id))) in
            repeat
                .grouping_fn_args
                .iter()
                .zip(&repeat.grouping_fn_arg_ids)
                .zip(&repeat.grouping_fn_ids)
                .enumerate()
        {
            if function_name != output_name || display_args.len() != argument_ids.len() {
                return Err(ContractLoweringError::InvalidRepeat {
                    detail: format!("GROUPING output {index} metadata is inconsistent"),
                });
            }
            let ordinal = child.output.len() + index;
            let output_column = &plan.output_columns[ordinal];
            if output_column.column_id != *output_id
                || *output_column.value_type.data_type() != DataType::Int64
                || output_column.value_type.nullable()
            {
                return Err(ContractLoweringError::OutputColumnMismatch {
                    node: "Repeat",
                    ordinal,
                    detail: "GROUPING output must be its exact non-null Int64 column".to_string(),
                });
            }
            let value = self.fragment_mut().add_value(
                value_type(output_column),
                ValueOrigin::NodeOutput {
                    node,
                    output_ordinal: checked_ordinal("Repeat output", ordinal)?,
                },
            )?;
            insert_output_column("Repeat", ordinal, output_column, value, &mut columns)?;
            let arguments = argument_ids
                .iter()
                .map(|column| {
                    child
                        .columns
                        .get(column)
                        .copied()
                        .ok_or(ContractLoweringError::UnknownColumnReference(*column))
                })
                .collect::<Result<Vec<_>, _>>()?;
            grouping_outputs.push(GroupingOutput {
                output: value,
                arguments: arguments.into_boxed_slice(),
            });
            output.push(value);
        }

        let _passthrough_map = child
            .output
            .iter()
            .copied()
            .zip(output.iter().copied())
            .filter(|(input, output)| input == output)
            .collect::<BTreeMap<_, _>>();
        // The keys are the domain every set is read against.
        let rollup_keys = repeat
            .all_rollup_column_ids
            .iter()
            .map(|column| {
                child
                    .columns
                    .get(column)
                    .copied()
                    .ok_or(ContractLoweringError::UnknownColumnReference(*column))
            })
            .collect::<Result<Vec<_>, _>>()?;
        self.fragment_mut().add_repeat(
            node,
            child.node,
            rollup_keys.into_boxed_slice(),
            grouping_sets.into_boxed_slice(),
            grouping_values.into_boxed_slice(),
            grouping_outputs.into_boxed_slice(),
            output.clone().into_boxed_slice(),
        )?;
        let properties = self
            .fragment_mut()
            .node_output_properties(node)
            .expect("the repeat was just inserted")
            .clone();
        Ok(LoweredNode {
            fragment: self.current_fragment,
            node,
            output: output.into_boxed_slice(),
            columns,
            properties,
            display_names: plan
                .output_columns
                .iter()
                .map(|column| column.name.clone())
                .collect::<Vec<_>>()
                .into_boxed_slice(),
        })
    }

    fn lower_table_function(
        &mut self,
        plan: &PhysicalPlanNode,
        table_function: &crate::planner::payload::PlanTableFunctionNode,
    ) -> Result<LoweredNode, ContractLoweringError> {
        let result = self.lower_table_function_inner(plan, table_function);
        if matches!(
            &result,
            Err(ContractLoweringError::Control(_)
                | ContractLoweringError::ConstantSource(
                    novarocks_constant_types::ConstantError::Limit(_)
                ))
        ) {
            return result;
        }
        if result.is_err() {
            self.work.flush()?;
        }
        result
    }

    fn lower_table_function_inner(
        &mut self,
        plan: &PhysicalPlanNode,
        table_function: &crate::planner::payload::PlanTableFunctionNode,
    ) -> Result<LoweredNode, ContractLoweringError> {
        expect_children(plan, 1)?;
        let child = self.lower_node(&plan.children[0])?;
        let binding = &table_function.binding;
        if binding.kind != novarocks_physical_plan::FunctionKind::Table
            || binding.logical_argument_count != table_function.args.len()
            || binding.selected.argument_types.len() != table_function.args.len()
        {
            return Err(ContractLoweringError::InvalidTableFunction {
                detail: "exact table-function kind or argument arity is inconsistent".to_string(),
            });
        }
        let novarocks_functions::FunctionResultType::Relation(result_types) =
            &binding.selected.result_type
        else {
            return Err(ContractLoweringError::InvalidTableFunction {
                detail: "binding does not carry a relation result schema".to_string(),
            });
        };
        let width = result_types.len() + usize::from(table_function.ordinality.is_some());
        if width != table_function.output_columns.len() {
            return Err(ContractLoweringError::ArityMismatch {
                context: "TableFunction relation result",
                expected: width,
                actual: table_function.output_columns.len(),
            });
        }
        let expected_plan_outputs = child.output.len().checked_add(width).ok_or_else(|| {
            ContractLoweringError::InvalidTableFunction {
                detail: "output arity overflowed".to_string(),
            }
        })?;
        if plan.output_columns.len() != expected_plan_outputs {
            return Err(ContractLoweringError::ArityMismatch {
                context: "TableFunction output",
                expected: expected_plan_outputs,
                actual: plan.output_columns.len(),
            });
        }
        require_output_shape(
            "TableFunction",
            &plan.output_columns[..child.output.len()],
            &plan.children[0].output_columns,
        )?;

        let node = self.fragment_mut().reserve_node_id()?;
        self.work.flush()?;
        let captured = capture_logical_call_arguments(
            binding,
            table_function.args.len(),
            table_function.args.iter(),
            self.constant_policy,
            self.control,
        )?;
        self.work.flush()?;
        let mut arguments = Vec::new();
        arguments
            .try_reserve_exact(table_function.args.len())
            .map_err(|_| CompileControlError::ResourceExhausted)?;
        self.work.step()?;
        self.work.flush()?;
        let mut channels = self.reserve_call_channels(captured.request().arguments.len())?;
        for (ordinal, argument) in table_function.args.iter().enumerate() {
            let channel = self.lower_captured_unbound_argument(
                node,
                argument,
                ordinal,
                &captured,
                &child.columns,
            )?;
            arguments.push(channel.expression);
            self.work.step()?;
            channels.push(channel);
            self.work.step()?;
        }
        self.work.flush()?;
        let arguments = arguments.into_boxed_slice();
        self.work.step()?;
        self.work.flush()?;
        let channels = channels.into_boxed_slice();
        self.work.step()?;
        let canonical = self.author_canonical_call_selection(
            node,
            &captured,
            None,
            novarocks_functions::PureCallLifecycle::Table,
            &arguments,
            &channels,
        )?;
        let selected = canonical.selected();
        let novarocks_functions::FunctionResultType::Relation(result_types) = &selected.result_type
        else {
            return Err(ContractLoweringError::InvalidTableFunction {
                detail: "canonical table owner selected a scalar result".into(),
            });
        };
        if selected.aggregate.is_some()
            || result_types.len() + usize::from(table_function.ordinality.is_some()) != width
        {
            return Err(ContractLoweringError::InvalidTableFunction {
                detail: "canonical table selection has inconsistent relation metadata".into(),
            });
        }
        self.work.flush()?;
        let mut retained_arguments = Vec::new();
        retained_arguments
            .try_reserve_exact(arguments.len())
            .map_err(|_| CompileControlError::ResourceExhausted)?;
        self.work.step()?;
        self.work.flush()?;
        for &argument in arguments.iter() {
            retained_arguments.push(argument);
            self.work.step()?;
        }
        self.work.flush()?;
        let retained_arguments = retained_arguments.into_boxed_slice();
        self.work.step()?;
        self.work.flush()?;
        let mut root_arguments = Vec::new();
        root_arguments
            .try_reserve_exact(arguments.len())
            .map_err(|_| CompileControlError::ResourceExhausted)?;
        for &definition in arguments.iter() {
            root_arguments.push(self.root_definition(
                node,
                definition,
                EvaluationDemand::Value,
                RootScope::Port(0),
            )?);
            self.work.step()?;
        }
        let root_arguments = root_arguments.into_boxed_slice();
        let mut output = child.output.to_vec();
        let mut outputs = child
            .output
            .iter()
            .copied()
            .map(TableFunctionOutput::PassThrough)
            .collect::<Vec<_>>();
        let mut columns = child.columns.clone();
        for (result_ordinal, ((column, plan_column), result_type)) in table_function
            .output_columns
            .iter()
            .zip(&plan.output_columns[child.output.len()..])
            .zip(result_types.iter())
            .enumerate()
        {
            if column.column_id != plan_column.column_id
                || column.value_type.data_type() != plan_column.value_type.data_type()
                || column.value_type.nullable() != plan_column.value_type.nullable()
            {
                return Err(ContractLoweringError::OutputColumnMismatch {
                    node: "TableFunction",
                    ordinal: child.output.len() + result_ordinal,
                    detail: "payload and physical output schema differ".to_string(),
                });
            }
            // The binding's relation schema is derived from the arguments it
            // was resolved against, so a nested column carries the connector's
            // decoration into it while the plan reads every type in its own
            // vocabulary.
            let mut expected = full_source_type(result_type);
            expected = expected
                .with_nullable(expected.nullable() || (table_function.is_left_join))
                .expect("validated root NULL contract");
            if value_type(plan_column) != expected {
                return Err(ContractLoweringError::OutputColumnMismatch {
                    node: "TableFunction",
                    ordinal: child.output.len() + result_ordinal,
                    detail: "output type differs from the bound relation schema".to_string(),
                });
            }
            let output_ordinal = child.output.len() + result_ordinal;
            let value = self.fragment_mut().add_value(
                expected,
                ValueOrigin::NodeOutput {
                    node,
                    output_ordinal: checked_ordinal("TableFunction output", output_ordinal)?,
                },
            )?;
            insert_output_column(
                "TableFunction",
                output_ordinal,
                plan_column,
                value,
                &mut columns,
            )?;
            outputs.push(TableFunctionOutput::FunctionResult {
                result_ordinal: checked_ordinal("TableFunction result", result_ordinal)?,
                value,
            });
            output.push(value);
        }
        if let Some(id) = table_function.ordinality {
            let ordinal = output.len();
            let column = &table_function.output_columns[result_types.len()];
            let plan_column = &plan.output_columns[ordinal];
            let ty = ValueType::new(DataType::Int64, true);
            if column.column_id != id
                || plan_column.column_id != id
                || value_type(column) != ty
                || value_type(plan_column) != ty
            {
                return Err(ContractLoweringError::OutputColumnMismatch {
                    node: "TableFunction",
                    ordinal,
                    detail: "ordinality must retain its own nullable BIGINT column".into(),
                });
            }
            let value = self.fragment_mut().add_value(
                ty,
                ValueOrigin::NodeOutput {
                    node,
                    output_ordinal: checked_ordinal("TableFunction ordinality", ordinal)?,
                },
            )?;
            insert_output_column("TableFunction", ordinal, plan_column, value, &mut columns)?;
            outputs.push(TableFunctionOutput::Ordinality(value));
            output.push(value);
        }
        let distribution = match &child.properties.distribution {
            Distribution::Broadcast
                if binding.semantics.volatility
                    != novarocks_physical_plan::FunctionVolatility::Immutable
                    || table_function
                        .args
                        .iter()
                        .any(|argument| !expression_is_replica_deterministic(argument)) =>
            {
                Distribution::Unconstrained
            }
            distribution => distribution.clone(),
        };
        let argument_types = selected
            .argument_types
            .clone_observed(|| self.work.step())?;
        let authored_result_types = result_types.clone_observed(|| self.work.step())?;
        self.fragment_mut().add_row_expanding(
            node,
            child.node,
            distribution,
            output.clone().into_boxed_slice(),
            NodeKind::TableFunction {
                function: BoundTableFunction {
                    legacy_metadata: Some(novarocks_expression_types::LegacyBindingMetadata {
                        semantic_parameters: Box::default(),
                        volatility: binding.semantics.volatility,
                        argument_evaluation: binding.semantics.argument_evaluation,
                        failure_behavior: binding.semantics.failure_behavior,
                        intrinsic_row_error: binding.semantics.intrinsic_row_error,
                    }),
                    function_id: binding.function_id.clone(),
                    overload: selected.overload.clone(),
                    argument_types,
                    // The schema the plan carries is the one its own values
                    // are read in; the binding's came from the arguments it
                    // was resolved against, decoration and all.
                    result_types: authored_result_types,
                },
                arguments: root_arguments,
                outputs: outputs.into_boxed_slice(),
                left_outer: table_function.is_left_join,
            },
        )?;
        self.work.flush()?;
        self.record_table_source(node, captured, retained_arguments, channels, canonical)?;
        let properties = self
            .fragment_mut()
            .node_output_properties(node)
            .expect("the table function was just inserted")
            .clone();
        Ok(LoweredNode {
            fragment: self.current_fragment,
            node,
            output: output.into_boxed_slice(),
            columns,
            properties,
            display_names: plan
                .output_columns
                .iter()
                .map(|column| column.name.clone())
                .collect::<Vec<_>>()
                .into_boxed_slice(),
        })
    }

    fn lower_window(
        &mut self,
        plan: &PhysicalPlanNode,
        window: &crate::planner::payload::PlanWindowNode,
        parent_projects: bool,
    ) -> Result<LoweredNode, ContractLoweringError> {
        expect_children(plan, 1)?;
        if window.window_exprs.is_empty() {
            return Err(ContractLoweringError::InvalidWindow {
                detail: "window expression list is empty".to_string(),
            });
        }
        require_output_shape("Window", &plan.output_columns, &window.output_columns)?;
        // A window node produces what reached it plus what its functions
        // answered, and publishes some of that -- a statement that filters on
        // a rank and then selects two columns publishes neither everything it
        // read nor everything it ranked. Each function's own output column is
        // found among the published ones, which is where its identity, type
        // and nullability are stated.
        let window_columns = window
            .window_exprs
            .iter()
            .map(|expression| {
                plan.output_columns
                    .iter()
                    .find(|column| column.column_id == expression.output_column_id)
                    .cloned()
                    .ok_or(ContractLoweringError::UnknownColumnReference(
                        expression.output_column_id,
                    ))
            })
            .collect::<Result<Vec<_>, _>>()?;
        let child = self.lower_node(&plan.children[0])?;
        let local =
            window
                .local
                .as_deref()
                .ok_or_else(|| ContractLoweringError::InvalidWindow {
                    detail: "missing local window plan".into(),
                })?;
        let child = self.lower_window_input(child, local, &plan.children[0].stats)?;
        let layout = self.describe_window_input(&child, local)?;
        let current = self.lower_window_group(
            child,
            &window.window_exprs,
            &window_columns,
            local.row_number,
        )?;
        self.publish_analytic_output(plan, current, layout, parent_projects)
    }

    /// Finds pattern matches over the same ordered partitions as a window.
    fn lower_row_pattern(
        &mut self,
        plan: &PhysicalPlanNode,
        pattern: &crate::planner::payload::PlanRowPatternNode,
        parent_projects: bool,
    ) -> Result<LoweredNode, ContractLoweringError> {
        expect_children(plan, 1)?;
        require_output_shape("RowPattern", &plan.output_columns, &pattern.output_columns)?;
        let invalid = |detail: &str| ContractLoweringError::InvalidWindow {
            detail: format!("row pattern {detail}"),
        };
        let child = self.lower_node(&plan.children[0])?;
        let local = pattern
            .local
            .as_deref()
            .ok_or_else(|| invalid("has no local plan"))?;
        let child = self.lower_window_input(child, local, &plan.children[0].stats)?;
        let layout = self.describe_window_input(&child, local)?;

        let spec = &pattern.spec;
        let node = self.fragment_mut().reserve_node_id()?;
        let column = |expr: &TypedExpr| {
            let column =
                identity_column_ref(expr).ok_or_else(|| invalid("key is not an input column"))?;
            child
                .columns
                .get(&column)
                .copied()
                .ok_or(ContractLoweringError::UnknownColumnReference(column))
        };
        let partition_by = spec
            .partition_by
            .iter()
            .map(column)
            .collect::<Result<Box<[_]>, _>>()?;
        let order_by = spec
            .order_by
            .iter()
            .map(|key| {
                Ok(OrderingKey {
                    value: column(&key.expr)?,
                    direction: if key.asc {
                        SortDirection::Ascending
                    } else {
                        SortDirection::Descending
                    },
                    null_ordering: if key.nulls_first {
                        NullOrdering::First
                    } else {
                        NullOrdering::Last
                    },
                })
            })
            .collect::<Result<Box<[_]>, ContractLoweringError>>()?;

        let internal = |ordinal| {
            Ok(ValueOrigin::RowPatternRead {
                node,
                ordinal: checked_ordinal("RowPattern read", ordinal)?,
            })
        };
        let mut row = BTreeMap::new();
        let rows = self.lower_pattern_reads(&spec.rows, &child, &mut row, internal)?;
        let mut visible = BTreeMap::new();
        let reads = self.lower_pattern_reads(&spec.reads, &child, &mut visible, |ordinal| {
            internal(rows.len() + ordinal)
        })?;
        let mut columns = child.columns.clone();
        let mut calls = Vec::with_capacity(spec.aggregates.len());
        for (ordinal, (call, fold)) in spec.aggregates.iter().enumerate() {
            let ordinal = checked_ordinal("RowPattern aggregate", ordinal)?;
            let lowered = self.lower_pattern_call(node, ordinal, call, &row)?;
            let columns = if fold.extent.is_condition() {
                &mut visible
            } else {
                &mut columns
            };
            columns.insert(call.output_column_id, lowered.output);
            calls.push(lowered);
        }
        let mut definitions = Vec::with_capacity(spec.definitions.len());
        for (label, condition) in &spec.definitions {
            let definition = self.lower_expression(node, condition, &visible)?;
            // A missing answer rejects the row like FALSE does.
            let root = self.root_definition(
                node,
                definition,
                EvaluationDemand::TruthOnly,
                RootScope::Port(1),
            )?;
            definitions.push((*label, root));
        }

        // The node carries its complete input, hidden sort keys included.
        let input_width = self.fragments[&self.current_fragment]
            .construction_node(child.node)
            .ok_or(ContractLoweringError::IdentitySpaceExhausted("node"))?
            .output
            .columns
            .len();
        let measures =
            self.lower_pattern_reads(&spec.measures, &child, &mut columns, |ordinal| {
                Ok(ValueOrigin::NodeOutput {
                    node,
                    output_ordinal: checked_ordinal("RowPattern output", input_width + ordinal)?,
                })
            })?;
        self.fragment_mut().add_row_pattern(
            node,
            child.node,
            novarocks_physical_plan::RowPatternSpec {
                partition_by,
                order_by,
                labels: spec
                    .labels
                    .iter()
                    .map(|name| name.as_str().into())
                    .collect(),
                pattern: spec.pattern.clone(),
                skip: spec.skip.clone(),
                output: spec.output,
                rows,
                reads,
                definitions: definitions.into_boxed_slice(),
                measures,
                calls: calls.into_boxed_slice(),
                folds: spec
                    .aggregates
                    .iter()
                    .map(|(_, fold)| fold.clone())
                    .collect(),
            },
        )?;
        let definition = self.fragments[&self.current_fragment]
            .construction_node(node)
            .expect("the row pattern was just inserted");
        let output = definition.output.columns.clone();
        let properties = definition.output_properties.clone();
        let current = LoweredNode {
            fragment: self.current_fragment,
            node,
            output,
            columns,
            properties,
            display_names: Box::default(),
        };
        self.publish_analytic_output(plan, current, layout, parent_projects)
    }

    /// An aggregate over matched rows starts and finishes in its node. A row
    /// outside every match has no result.
    fn lower_pattern_call(
        &mut self,
        node: NodeId,
        ordinal: u32,
        call: &crate::planner::payload::AggregateCall,
        row: &BTreeMap<ColumnId, ValueId>,
    ) -> Result<ContractAggregateCall, ContractLoweringError> {
        let phase = AggregatePhase::Single;
        if call.distinct || !call.source.order_by().is_empty() || call.source.filter().is_some() {
            return Err(ContractLoweringError::InvalidAggregate {
                detail: "row pattern aggregate has DISTINCT, ORDER BY or FILTER",
            });
        }
        let original = lower_aggregate_binding(call, phase, &mut self.work)?;
        let logical = self.capture_aggregate_source(&call.source)?;
        let mut channels = match logical.captured() {
            Some(_) => Some(self.reserve_call_channels(call.source.arguments().len())?),
            None => None,
        };
        let arguments =
            self.lower_update_arguments(node, call, &original, &logical, channels.as_mut(), row)?;
        let id = self.allocate_aggregate_call()?;
        let original_output = original
            .output_type()
            .ok_or(ContractLoweringError::InvalidAggregate {
                detail: "row pattern aggregate has no result",
            })?
            .clone();
        let (binding, output_type, canonical) =
            self.select_update_call(node, call, original, &original_output, &logical, channels)?;
        let output_type = output_type
            .with_nullable(true)
            .expect("validated root NULL contract");
        let output = self
            .fragment_mut()
            .add_value(output_type, ValueOrigin::AggregateResult { call: id })?;
        self.record_aggregate_source(
            novarocks_physical_plan::PhysicalCallSite::Aggregate {
                node,
                call: ordinal,
            },
            LoweredAggregateSourceEntry {
                logical,
                canonical,
                phase,
                runtime: AggregateRuntimeDemand::Update,
                target: AggregateSourceTarget::Aggregate(id),
            },
        )?;
        Ok(ContractAggregateCall {
            filter_root: None,
            id,
            binding,
            arguments: arguments.into_boxed_slice(),
            distinct: false,
            order_by: Box::default(),
            output,
        })
    }

    /// A read keeps its source type and admits a missing row.
    fn lower_pattern_reads(
        &mut self,
        reads: &[crate::common::PatternRead],
        child: &LoweredNode,
        columns: &mut BTreeMap<ColumnId, ValueId>,
        origin: impl Fn(usize) -> Result<ValueOrigin, ContractLoweringError>,
    ) -> Result<
        Box<[novarocks_scalar_types::RowPatternRead<ValueId, ValueId>]>,
        ContractLoweringError,
    > {
        let mut lowered = Vec::with_capacity(reads.len());
        for (ordinal, read) in reads.iter().enumerate() {
            self.work.step()?;
            let (source, ty) = match read.source {
                RowPatternSource::Input(column) => {
                    let source = child
                        .columns
                        .get(&column)
                        .copied()
                        .ok_or(ContractLoweringError::UnknownColumnReference(column))?;
                    let ty = self
                        .value_declared_type(source)?
                        .with_nullable(true)
                        .expect("validated root NULL contract");
                    (RowPatternSource::Input(source), ty)
                }
                RowPatternSource::Classifier => (
                    RowPatternSource::Classifier,
                    ValueType::new(DataType::Utf8, true),
                ),
                RowPatternSource::MatchNumber => (
                    RowPatternSource::MatchNumber,
                    ValueType::new(DataType::Int64, true),
                ),
            };
            let output = self.fragment_mut().add_value(ty, origin(ordinal)?)?;
            columns.insert(read.output, output);
            lowered.push(novarocks_scalar_types::RowPatternRead {
                source,
                navigation: read.navigation.clone(),
                output,
            });
        }
        Ok(lowered.into_boxed_slice())
    }

    /// Publishes the visible columns of an operator that carries its complete
    /// input beside the values it adds.
    fn publish_analytic_output(
        &mut self,
        plan: &PhysicalPlanNode,
        mut current: LoweredNode,
        layout: String,
        parent_projects: bool,
    ) -> Result<LoweredNode, ContractLoweringError> {
        self.plan_builder.add_annotation(PlanAnnotation {
            subject: novarocks_physical_plan::AnnotationSubject::Node(
                current.fragment,
                current.node,
            ),
            key: crate::explain::completed::WINDOW_INPUT_KEY.into(),
            value: layout.into_boxed_str(),
        });
        // Window physically appends every call to the complete input. A sort
        // between groups passes that entire port through. Publish the selected
        // layout with a real projection so the next group sees exactly the
        // input prefix used to assign its result ordinals.
        let visible = plan
            .output_columns
            .iter()
            .map(|column| {
                current.columns.get(&column.column_id).copied().ok_or(
                    ContractLoweringError::UnknownColumnReference(column.column_id),
                )
            })
            .collect::<Result<Vec<_>, _>>()?;
        if current.output.as_ref() != visible.as_slice() {
            current.columns = plan
                .output_columns
                .iter()
                .zip(&visible)
                .map(|(column, &value)| (column.column_id, value))
                .collect();
            // A directly consuming Project already reads by column identity
            // and publishes its own layout. Keep the complete physical port
            // until that Project, with only the visible column IDs in scope.
            if parent_projects {
                return Ok(current);
            }
            let node = self.fragment_mut().reserve_node_id()?;
            let mut expressions = Vec::with_capacity(visible.len());
            for &value in &visible {
                self.work.step()?;
                let ty = self.value_declared_type(value)?;
                let definition =
                    self.add_unscoped_expression(node, ty, ContractExprKind::input(value))?;
                let root = self.root_definition(
                    node,
                    definition,
                    EvaluationDemand::Value,
                    RootScope::Port(0),
                )?;
                expressions.push((root, value));
            }
            self.record_state_projection(node, &current, &expressions)?;
            self.fragment_mut().add_project(
                node,
                current.node,
                expressions.into_boxed_slice(),
                visible.clone().into_boxed_slice(),
            )?;
            current.node = node;
            current.properties = self
                .fragment_mut()
                .node_output_properties(node)
                .expect("window output projection was just inserted")
                .clone();
        }
        current.output = visible.into_boxed_slice();
        current.display_names = plan
            .output_columns
            .iter()
            .map(|column| column.name.clone())
            .collect::<Vec<_>>()
            .into_boxed_slice();
        Ok(current)
    }

    fn describe_window_input(
        &mut self,
        child: &LoweredNode,
        local: &crate::planner::physical::LocalWindowPlan,
    ) -> Result<String, ContractLoweringError> {
        use std::fmt::Write;
        let mut output = String::from("E=[");
        for (i, key) in local.effective_keys.iter().enumerate() {
            self.work.step()?;
            let id = child
                .columns
                .get(key)
                .ok_or(ContractLoweringError::UnknownColumnReference(*key))?;
            if i > 0 {
                output.push_str(", ");
            }
            write!(output, "v{}", id.get()).expect("String write");
        }
        output.push_str("], ");
        if local.hash_keys.is_empty() {
            output.push_str("layout=Single");
        } else {
            output.push_str("H=[");
            for (i, value) in child.properties.local.keys().iter().enumerate() {
                self.work.step()?;
                if i > 0 {
                    output.push_str(", ");
                }
                write!(output, "v{}", value.get()).expect("String write");
            }
            output.push(']');
        }
        let scope = if child.properties.ordering.is_empty() {
            "Unordered"
        } else if local.hash_keys.is_empty() {
            "InstanceStream"
        } else {
            "PartitionLanes"
        };
        write!(
            output,
            ", width=TaskDOP({:?}), scope={scope}, physical-order=[",
            local.width
        )
        .expect("String write");
        for (i, key) in child.properties.ordering.iter().enumerate() {
            self.work.step()?;
            if i > 0 {
                output.push_str(", ");
            }
            write!(
                output,
                "v{} {} NULLS {}",
                key.value.get(),
                if key.direction == SortDirection::Ascending {
                    "ASC"
                } else {
                    "DESC"
                },
                if key.null_ordering == NullOrdering::First {
                    "FIRST"
                } else {
                    "LAST"
                }
            )
            .expect("String write");
        }
        let mode = match &local.sort {
            Some(sort) if sort.sort.partition_limit.is_some() => "PartitionTopN",
            Some(sort) if sort.known_prefix > 0 => "Incremental",
            Some(_) => "Full",
            None if local.row_number.is_some() => "None",
            None => "Direct",
        };
        write!(output, "], prefix={}, sort={mode}", local.known_prefix).expect("String write");
        if let Some(number) = local.row_number {
            if let Some(k) = number.limit {
                write!(output, ", K={k}").expect("String write");
            } else {
                output.push_str(", K=unbounded");
            }
        }
        Ok(output)
    }

    fn lower_window_input(
        &mut self,
        mut child: LoweredNode,
        local: &crate::planner::physical::LocalWindowPlan,
        stats: &crate::planner::physical::PhysicalPlanStats,
    ) -> Result<LoweredNode, ContractLoweringError> {
        use crate::planner::physical::LocalExchange;
        use novarocks_physical_plan::LocalExchange as Action;
        // An unpartitioned consumer above a real single stream does not
        // constrain the Task. A singleton placement alone is insufficient.
        if !local.effective_keys.is_empty()
            || child.properties.local != novarocks_physical_plan::LocalLayout::Single
        {
            self.window_widths.insert(child.fragment, local.width);
        }
        if let Some(exchange) = &local.exchange {
            let action = match exchange {
                LocalExchange::Gather => Action::Gather,
                LocalExchange::HashToLanes(keys) => Action::HashToLanes(
                    keys.iter()
                        .map(|key| {
                            child
                                .columns
                                .get(key)
                                .copied()
                                .ok_or(ContractLoweringError::UnknownColumnReference(*key))
                        })
                        .collect::<Result<_, _>>()?,
                ),
            };
            child =
                self.append_local_exchange(child, action, stats, local.exchange_cost.as_ref())?;
        }
        if let Some(sort) = &local.sort {
            child = self.append_sort(child, &sort.sort, SortMode::Global, sort.known_prefix, 0)?;
            self.annotate_window_input(&child, stats, Some(&sort.cost))?;
        }
        Ok(child)
    }

    fn annotate_window_input(
        &mut self,
        child: &LoweredNode,
        stats: &crate::planner::physical::PhysicalPlanStats,
        cost: Option<&crate::planner::physical::PlannerCostEstimate>,
    ) -> Result<(), ContractLoweringError> {
        let key = crate::compiler::SqlExplainNodeKey::new(child.fragment, child.node);
        if let Some(display) = self.display.as_deref_mut() {
            display
                .estimate(key, stats, cost, false)
                .map_err(|e| ContractLoweringError::Display(Box::new(e)))?;
        } else {
            let _ = self.detail.estimate(key, stats, cost, false);
        }
        if let Some(estimates) = estimates::node_estimates(stats, cost) {
            self.plan_builder.add_annotation(PlanAnnotation {
                subject: novarocks_physical_plan::AnnotationSubject::Node(
                    child.fragment,
                    child.node,
                ),
                key: estimates::ESTIMATES_KEY.into(),
                value: estimates.into_boxed_str(),
            });
        }
        Ok(())
    }

    fn lower_window_group(
        &mut self,
        child: LoweredNode,
        expressions: &[crate::planner::payload::WindowExpr],
        output_columns: &[OutputColumn],
        row_number: Option<crate::planner::physical::RowNumberPlan>,
    ) -> Result<LoweredNode, ContractLoweringError> {
        let first = expressions
            .first()
            .ok_or_else(|| ContractLoweringError::InvalidWindow {
                detail: "window group is empty".to_string(),
            })?;
        let node = self.fragment_mut().reserve_node_id()?;
        let partition_by =
            lower_window_partition_expressions(self, node, &first.partition_by, &child.columns)?;
        let order_by = self
            .lower_ordering(node, &first.order_by, &child.columns)?
            .expressions;
        // Window physically appends calls to its entire input port. A lower
        // window can hide sort keys from SQL while a sort still carries them.
        // Use that actual prefix for both the port and the call origins.
        let mut output = self.fragments[&self.current_fragment]
            .construction_node(child.node)
            .ok_or(ContractLoweringError::IdentitySpaceExhausted("node"))?
            .output
            .columns
            .to_vec();
        let input_width = output.len();
        let mut columns = child.columns.clone();
        let mut window_calls = Vec::with_capacity(expressions.len());
        for (index, (expression, output_column)) in
            expressions.iter().zip(output_columns).enumerate()
        {
            if expression.output_column_id != output_column.column_id
                || expression.result_type != *output_column.value_type.data_type()
            {
                return Err(ContractLoweringError::OutputColumnMismatch {
                    node: "Window",
                    ordinal: input_width + index,
                    detail: "window output identity differs".to_string(),
                });
            }
            let original_type = window_result_type(&expression.binding)?;
            if original_type != value_type(output_column) {
                return Err(ContractLoweringError::OutputColumnMismatch {
                    node: "Window",
                    ordinal: input_width + index,
                    detail: "window output type differs from its original function binding".into(),
                });
            }
            let pending = self.lower_window_call(node, expression, &child.columns)?;
            self.work.flush()?;
            let expression_type = pending.binding.result_type.clone();
            self.work.step()?;
            // The actual expression owns the answer. An older declaration
            // may omit root null extension, but cannot change the carrier,
            // logical or nested facts, or widen an exact nonnullable answer.
            if expression_type != published_value_type(&original_type, &expression_type) {
                return Err(ContractLoweringError::OutputColumnMismatch {
                    node: "Window",
                    ordinal: input_width + index,
                    detail: "window output type differs from its exact function binding"
                        .to_string(),
                });
            }
            let value = self.fragment_mut().add_value(
                expression_type,
                ValueOrigin::NodeOutput {
                    node,
                    output_ordinal: checked_ordinal("Window output", input_width + index)?,
                },
            )?;
            insert_output_column(
                "Window",
                input_width + index,
                output_column,
                value,
                &mut columns,
            )?;
            let site = novarocks_physical_plan::PhysicalCallSite::Window {
                node,
                call: checked_ordinal("Window call", index)?,
            };
            let (call, source) = pending.into_call(value);
            self.work.flush()?;
            let key = (self.current_fragment, site);
            let duplicate = self.call_sources.window_entries.contains_key(&key);
            self.work.step()?;
            if duplicate {
                return Err(ContractLoweringError::InvalidFunctionBinding {
                    detail: "window source emission is duplicated".into(),
                });
            }
            self.definition_order
                .entry(self.current_fragment)
                .or_default()
                .events
                .try_reserve(1)
                .map_err(|_| CompileControlError::ResourceExhausted)?;
            self.call_sources.window_entries.insert(key, source);
            self.work.step()?;
            self.definition_order
                .get_mut(&self.current_fragment)
                .expect("reserved original nullable construction order")
                .events
                .push(NullableEmission::Window { site });
            self.work.step()?;
            window_calls.push(call);
            self.work.step()?;
            output.push(value);
        }
        let properties = child.properties.clone();
        let window = WindowSpec {
            partition_by,
            order_by,
            calls: window_calls.into_boxed_slice(),
        };
        let kind = match row_number {
            Some(number) => NodeKind::RowNumber(novarocks_physical_plan::RowNumberSpec {
                window,
                limit: number.limit,
            }),
            None => NodeKind::Window(window),
        };
        self.fragment_mut().add_row_widening(
            node,
            child.node,
            output.clone().into_boxed_slice(),
            kind,
        )?;
        let mut display_names = child.display_names.to_vec();
        display_names.extend(output_columns.iter().map(|column| column.name.clone()));
        Ok(LoweredNode {
            fragment: self.current_fragment,
            node,
            output: output.into_boxed_slice(),
            columns,
            properties,
            display_names: display_names.into_boxed_slice(),
        })
    }

    fn lower_window_call(
        &mut self,
        owner: NodeId,
        window: &crate::planner::payload::WindowExpr,
        visible: &BTreeMap<ColumnId, ValueId>,
    ) -> Result<LoweredWindowCall, ContractLoweringError> {
        let result = self.lower_window_call_inner(owner, window, visible);
        if matches!(
            &result,
            Err(ContractLoweringError::Control(_)
                | ContractLoweringError::ConstantSource(
                    novarocks_constant_types::ConstantError::Limit(_)
                ))
        ) {
            return result;
        }
        if result.is_err() {
            self.work.flush()?;
        }
        result
    }

    fn lower_window_call_inner(
        &mut self,
        owner: NodeId,
        window: &crate::planner::payload::WindowExpr,
        visible: &BTreeMap<ColumnId, ValueId>,
    ) -> Result<LoweredWindowCall, ContractLoweringError> {
        let binding = &window.binding;
        if binding.logical_argument_count != window.args.len()
            || binding.selected.argument_types.len()
                != window.args.len() + window.function_order_by.len()
        {
            return Err(ContractLoweringError::InvalidWindow {
                detail: "function binding arity differs from arguments and function ORDER BY"
                    .to_string(),
            });
        }
        let result_type = window_result_type(binding)?;
        // Compare the actual payload with the exact selected carrier; nested
        // source names, metadata and dictionary facts remain authoritative.
        if *result_type.data_type() != window.result_type {
            return Err(ContractLoweringError::InvalidWindow {
                detail: "window payload result type differs from its exact binding".to_string(),
            });
        }
        let aggregate_source = match binding.kind {
            novarocks_physical_plan::FunctionKind::Window => {
                if window.aggregate_binding.is_some()
                    || window.distinct
                    || !window.function_order_by.is_empty()
                {
                    return Err(ContractLoweringError::InvalidWindow {
                        detail: "window function carries aggregate-only semantics".to_string(),
                    });
                }
                None
            }
            novarocks_physical_plan::FunctionKind::Aggregate => {
                let aggregate = window.aggregate_binding.as_ref().ok_or_else(|| {
                    ContractLoweringError::InvalidWindow {
                        detail: "aggregate window lacks its exact aggregate binding".to_string(),
                    }
                })?;
                if aggregate != binding {
                    return Err(ContractLoweringError::InvalidWindow {
                        detail: "aggregate window carries two different function bindings"
                            .to_string(),
                    });
                }
                if aggregate.selected.aggregate.is_some() != window.function_order_by.is_empty() {
                    return Err(ContractLoweringError::InvalidWindow {
                        detail: "aggregate window ordering and state capability differ".into(),
                    });
                }
                Some(aggregate)
            }
            other => {
                return Err(ContractLoweringError::InvalidWindow {
                    detail: format!("window call carries {other:?} function kind"),
                });
            }
        };
        self.work.flush()?;
        let captured = capture_logical_call_arguments(
            binding,
            window.args.len(),
            window
                .args
                .iter()
                .chain(window.function_order_by.iter().map(|key| &key.expr)),
            self.constant_policy,
            self.control,
        )?;
        self.work.flush()?;
        let mut args = Vec::new();
        args.try_reserve_exact(window.args.len())
            .map_err(|_| CompileControlError::ResourceExhausted)?;
        self.work.step()?;
        self.work.flush()?;
        let mut channels = self.reserve_call_channels(captured.request().arguments.len())?;
        for (ordinal, (argument, expected)) in window
            .args
            .iter()
            .zip(binding.selected.argument_types.iter())
            .enumerate()
        {
            let channel = self.lower_captured_scalar_argument(
                owner, argument, ordinal, &captured, visible, expected,
            )?;
            args.push(channel.expression);
            self.work.step()?;
            channels.push(channel);
            self.work.step()?;
        }
        self.work.flush()?;
        let args = args.into_boxed_slice();
        self.work.step()?;
        self.work.flush()?;
        let mut arguments = Vec::new();
        self.work.flush()?;
        arguments
            .try_reserve_exact(args.len())
            .map_err(|_| CompileControlError::ResourceExhausted)?;
        self.work.step()?;
        for (ordinal, definition) in args.iter().copied().enumerate() {
            let scope = match &binding.selected.argument_types[ordinal] {
                FunctionArgumentType::Lambda { .. } => RootScope::AggregateCallback(ordinal as u32),
                _ => RootScope::Port(0),
            };
            arguments.push(self.root_definition(
                owner,
                definition,
                EvaluationDemand::Value,
                scope,
            )?);
            self.work.step()?;
        }
        self.work.flush()?;
        let arguments = arguments.into_boxed_slice();
        self.work.step()?;
        let mut function_order_by = Vec::new();
        function_order_by
            .try_reserve_exact(window.function_order_by.len())
            .map_err(|_| CompileControlError::ResourceExhausted)?;
        self.work.step()?;
        self.work.flush()?;
        for (ordinal, key) in window.function_order_by.iter().enumerate() {
            let channel = self.lower_captured_unbound_argument(
                owner,
                &key.expr,
                window.args.len() + ordinal,
                &captured,
                visible,
            )?;
            function_order_by.push(SortExpr {
                expr: self.root_definition(
                    owner,
                    channel.expression,
                    EvaluationDemand::Value,
                    RootScope::Port(0),
                )?,
                direction: if key.asc {
                    SortDirection::Ascending
                } else {
                    SortDirection::Descending
                },
                null_ordering: if key.nulls_first {
                    NullOrdering::First
                } else {
                    NullOrdering::Last
                },
            });
            self.work.step()?;
            channels.push(channel);
            self.work.step()?;
        }
        self.work.flush()?;
        let function_order_by = function_order_by.into_boxed_slice();
        self.work.step()?;
        self.work.flush()?;
        let mut selection_arguments = Vec::new();
        selection_arguments
            .try_reserve_exact(captured.request().arguments.len())
            .map_err(|_| CompileControlError::ResourceExhausted)?;
        self.work.step()?;
        for channel in &channels {
            selection_arguments.push(channel.expression);
            self.work.step()?;
        }
        self.work.flush()?;
        let channels = channels.into_boxed_slice();
        self.work.step()?;
        let lifecycle = if aggregate_source.is_some() {
            novarocks_functions::PureCallLifecycle::AggregateWindow {
                distinct: window.distinct,
                ordered: !window.function_order_by.is_empty(),
            }
        } else {
            novarocks_functions::PureCallLifecycle::Window
        };
        let canonical = self.author_canonical_call_selection(
            owner,
            &captured,
            Some(SqlExpressionCallKind::Window),
            lifecycle,
            &selection_arguments,
            &channels,
        )?;
        let selected = canonical.selected();
        let novarocks_functions::FunctionResultType::Scalar(result_type) = &selected.result_type
        else {
            return Err(ContractLoweringError::InvalidWindow {
                detail: "canonical window owner selected a relation result".into(),
            });
        };
        if binding.kind == novarocks_physical_plan::FunctionKind::Window
            && selected.aggregate.is_some()
        {
            return Err(ContractLoweringError::InvalidWindow {
                detail: "canonical window selection carries aggregate state".into(),
            });
        }
        self.work.flush()?;
        let aggregate_binding = aggregate_source
            .map(|aggregate| {
                lower_captured_aggregate_binding(
                    aggregate,
                    window.args.len(),
                    window.function_order_by.len(),
                    selected,
                    AggregatePhase::Single,
                    &mut self.work,
                )
            })
            .transpose()?;
        self.work.step()?;
        self.work.flush()?;
        let function = bound_function_from_selection(binding, selected, result_type);
        self.work.step()?;
        self.work.flush()?;
        let frame = window
            .window_frame
            .as_ref()
            .map(|frame| self.lower_window_frame(owner, frame, visible))
            .transpose()?;
        self.work.flush()?;
        let source_arguments = selection_arguments.into_boxed_slice();
        self.work.step()?;
        Ok(LoweredWindowCall {
            binding: function,
            distinct: window.distinct,
            arguments,
            order_by: function_order_by,
            frame,
            ignore_nulls: window.ignore_nulls,
            aggregate_binding: aggregate_binding.map(Box::new),
            source: LoweredWindowSourceEntry {
                lifecycle,
                captured,
                canonical_operational: canonical,
                arguments: source_arguments,
                channels,
            },
        })
    }

    fn lower_window_frame(
        &mut self,
        owner: NodeId,
        frame: &crate::analysis::WindowFrame,
        visible: &BTreeMap<ColumnId, ValueId>,
    ) -> Result<ContractWindowFrame, ContractLoweringError> {
        let projected = frame.try_map(|input| {
            self.work.step()?;
            let expr = self.lower_expression(owner, input, visible)?;
            self.root_definition(owner, expr, EvaluationDemand::Value, RootScope::Port(0))
        })?;
        Ok(ContractWindowFrame {
            units: projected.frame_type,
            start: projected.start,
            end: projected.end,
            exclusion: projected.exclusion,
        })
    }

    fn lower_generate_series(
        &mut self,
        plan: &PhysicalPlanNode,
        series: &crate::planner::payload::PlanGenerateSeriesNode,
    ) -> Result<LoweredNode, ContractLoweringError> {
        expect_children(plan, 0)?;
        if plan.output_columns.len() != 1 {
            return Err(ContractLoweringError::ArityMismatch {
                context: "GenerateSeries output",
                expected: 1,
                actual: plan.output_columns.len(),
            });
        }
        let column = &plan.output_columns[0];
        if column.column_id != series.output_column_id
            || column.name != series.column_name
            || *column.value_type.data_type() != DataType::Int64
            || column.value_type.nullable()
        {
            return Err(ContractLoweringError::OutputColumnMismatch {
                node: "GenerateSeries",
                ordinal: 0,
                detail: "payload requires its exact non-nullable Int64 output column".to_string(),
            });
        }
        if series.step == 0 {
            return Err(ContractLoweringError::InvalidGenerateSeries {
                detail: "step is zero",
            });
        }
        let node = self.fragment_mut().reserve_node_id()?;
        let start = self.literal_i64_expression(node, series.start)?;
        let stop = self.literal_i64_expression(node, series.end)?;
        let step = self.literal_i64_expression(node, series.step)?;
        let start =
            self.root_definition(node, start, EvaluationDemand::Value, RootScope::AllPorts)?;
        let stop =
            self.root_definition(node, stop, EvaluationDemand::Value, RootScope::AllPorts)?;
        let step =
            self.root_definition(node, step, EvaluationDemand::Value, RootScope::AllPorts)?;
        let value = self.fragment_mut().add_value(
            value_type(column),
            ValueOrigin::NodeOutput {
                node,
                output_ordinal: 0,
            },
        )?;
        let properties = singleton_properties();
        self.fragment_mut()
            .add_generate_series(node, start, stop, Some(step), value)?;
        Ok(LoweredNode {
            fragment: self.current_fragment,
            node,
            output: Box::from([value]),
            columns: BTreeMap::from([(column.column_id, value)]),
            properties,
            display_names: Box::from([column.name.clone()]),
        })
    }

    fn literal_i64_expression(
        &mut self,
        owner: NodeId,
        value: i64,
    ) -> Result<ExprId, ContractLoweringError> {
        self.author_literal_expression(
            owner,
            &LiteralValue::Int(value),
            ValueType::new(DataType::Int64, false),
        )
    }

    /// Validate each cell against the common source declaration before deciding
    /// whether this exact syntax occurrence can enter a first-created run.
    fn values_literal_type(
        &mut self,
        expression: &TypedExpr,
        target: &ValueType,
        row_ordinal: usize,
        column_ordinal: usize,
    ) -> Result<Option<ValueType>, ContractLoweringError> {
        let source = expression_type(expression);
        if source.nullable() && !target.nullable()
            || !novarocks_scalar_types::trino_can_coerce(
                source.value_type(),
                target.value_type(),
                &mut self.work,
            )?
        {
            return Err(ContractLoweringError::ExpressionTypeMismatch {
                context: format!("Values row {row_ordinal} column {column_ordinal}"),
                expected: target.clone(),
                actual: source,
            });
        }

        if matches!(expression.kind, ExprKind::Literal(_))
            && source.same_physical_binding_ignoring_root_nullability_observed(target, || {
                self.control
                    .checkpoint(CompilePhase::LowerProgram, 1)
                    .map_err(ContractLoweringError::from)
            })?
        {
            return Ok(Some(target.clone()));
        }
        Ok(None)
    }

    fn author_values_literal_run(
        &mut self,
        values: &crate::planner::payload::PlanValuesNode,
        row: usize,
        column: usize,
        ty: &ValueType,
    ) -> Result<novarocks_constant_types::ConstantPool, ContractLoweringError> {
        let mut prefix = crate::constant::SyntaxLiteralPrefix::new(ty);
        for next in values.rows.iter().skip(row) {
            self.work.step()?;
            let Some(expression) = next.get(column) else {
                break;
            };
            let ExprKind::Literal(literal) = &expression.kind else {
                break;
            };
            let source = expression_type(expression);
            if source.nullable() && !ty.nullable()
                || !source.same_physical_binding_ignoring_root_nullability_observed(ty, || {
                    self.control
                        .checkpoint(CompilePhase::LowerProgram, 1)
                        .map_err(ContractLoweringError::from)
                })?
            {
                break;
            }
            if !prefix.try_push(literal)? {
                break;
            }
        }
        self.work.flush()?;
        let checked = values
            .rows
            .iter()
            .skip(row)
            .take(prefix.len())
            .map(|cells| {
                let ExprKind::Literal(literal) = &cells[column].kind else {
                    unreachable!("the checked literal prefix contains only syntax literals");
                };
                literal
            });
        let pool = prefix.materialize(checked, self.control)?;
        self.work.flush()?;
        Ok(pool)
    }

    fn lower_values_expression(
        &mut self,
        owner: NodeId,
        expression: &TypedExpr,
        target: &ValueType,
    ) -> Result<ExprId, ContractLoweringError> {
        // A cell keeps its analyzed type until here, so a NULL cell is typed
        // by its column as it is lowered rather than converted afterwards.
        let lowered = self.lower_expression_as(
            owner,
            expression,
            &BTreeMap::new(),
            target,
            novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
            None,
        )?;
        let lowered_type = self.expression_value_type(owner, lowered)?;
        if lowered_type == *target {
            return Ok(lowered);
        }

        let condition = self.author_literal_expression(
            owner,
            &LiteralValue::Bool(true),
            ValueType::new(DataType::Boolean, false),
        )?;
        let otherwise =
            self.author_literal_expression(owner, &LiteralValue::Null, target.clone())?;
        self.add_unscoped_expression(
            owner,
            target.clone(),
            ContractExprKind::Case {
                ieee_float_equality: false,
                operand: None,
                when_then: Box::from([(condition, lowered)]),
                else_expr: Some(otherwise),
            },
        )
    }

    /// Lowers one ordering, and the ordering property it establishes.
    ///
    /// A node sorts by whatever the statement wrote, expression or column.
    /// What it can hand downstream is narrower: an ordering property names
    /// values, so a key the statement wrote as an expression leaves nothing
    /// for a reader above to rely on. The property is therefore claimed only
    /// where every key is a value, which is the same all-or-nothing rule the
    /// contract reads a node's ordering by.
    fn lower_ordering(
        &mut self,
        owner: NodeId,
        items: &[crate::analysis::SortItem],
        visible: &BTreeMap<ColumnId, ValueId>,
    ) -> Result<LoweredOrdering, ContractLoweringError> {
        let mut expressions = Vec::with_capacity(items.len());
        let mut ordering = Vec::with_capacity(items.len());
        let mut claimable = true;
        for item in items {
            let value = match identity_column_ref(&item.expr) {
                Some(column) => Some(
                    visible
                        .get(&column)
                        .copied()
                        .ok_or(ContractLoweringError::UnknownColumnReference(column))?,
                ),
                None => {
                    claimable = false;
                    None
                }
            };
            let expression = self.lower_expression(owner, &item.expr, visible)?;
            let expression = self.root_definition(
                owner,
                expression,
                EvaluationDemand::Value,
                RootScope::Port(0),
            )?;
            let direction = if item.asc {
                SortDirection::Ascending
            } else {
                SortDirection::Descending
            };
            let null_ordering = if item.nulls_first {
                NullOrdering::First
            } else {
                NullOrdering::Last
            };
            expressions.push(SortExpr {
                expr: expression,
                direction,
                null_ordering,
            });
            if let Some(value) = value {
                ordering.push(OrderingKey {
                    value,
                    direction,
                    null_ordering,
                });
            }
        }
        Ok(LoweredOrdering {
            expressions: expressions.into_boxed_slice(),
            properties: if claimable {
                ordering.into_boxed_slice()
            } else {
                Box::default()
            },
        })
    }

    /// Flattens a same-operator `AND`/`OR` chain into one ordered argument list.
    ///
    /// The optimizer builds these connectives as binary trees, so a filter
    /// panel emitting N conditions arrives as an N-deep chain. Collecting the
    /// operands iteratively keeps both the lowering cost and the resulting
    /// contract expression proportional to N in width rather than depth, which
    /// is what stops an ordinary wide predicate from reading as a pathological
    /// one. Traversal preserves left-to-right order, so short-circuit and any
    /// argument failure stay exactly where SQL put them.
    fn lower_boolean_connective(
        &mut self,
        owner: NodeId,
        root: &TypedExpr,
        connective: crate::common::BooleanOp,
        visible: &BTreeMap<ColumnId, ValueId>,
    ) -> Result<Box<[ExprId]>, ContractLoweringError> {
        self.scalar_emission(owner)
            .lower_boolean_connective(root, connective, visible)
    }

    fn lower_expression(
        &mut self,
        owner: NodeId,
        expression: &TypedExpr,
        visible: &BTreeMap<ColumnId, ValueId>,
    ) -> Result<ExprId, ContractLoweringError> {
        self.scalar_emission(owner)
            .lower_expression(expression, visible)
    }

    fn lower_expression_inner(
        &mut self,
        owner: NodeId,
        expression: &TypedExpr,
        visible: &BTreeMap<ColumnId, ValueId>,
    ) -> Result<ExprId, ContractLoweringError> {
        self.scalar_emission(owner)
            .lower_expression_inner(expression, visible)
    }

    /// Author the actual call signature before its parent enters
    /// the same builder. Original logical capture and actual canonical metadata
    /// remain distinct; neither is a fresh effect or kernel capability proof.
    fn author_canonical_call_selection(
        &mut self,
        owner: NodeId,
        captured: &CapturedLogicalCallArguments,
        kind: Option<SqlExpressionCallKind>,
        lifecycle: novarocks_functions::PureCallLifecycle,
        arguments: &[ExprId],
        channels: &[LoweredOperationalChannel],
    ) -> Result<Arc<CanonicalCallOperationalRequest>, ContractLoweringError> {
        self.scalar_emission(owner)
            .author_canonical_call_selection(captured, kind, lifecycle, arguments, channels)
    }

    fn select_canonical_operational_request(
        &mut self,
        binding: &SqlFunctionBinding,
        logical_argument_count: usize,
        arguments: &[novarocks_functions::FunctionArgument],
    ) -> Result<Arc<novarocks_functions::FunctionBindingSelection>, ContractLoweringError> {
        scalar_emission::select_canonical_operational_request(
            &self.functions,
            self.control,
            &mut self.work,
            binding,
            logical_argument_count,
            arguments,
        )
    }

    fn select_canonical_request_with_constraint(
        &mut self,
        binding: &SqlFunctionBinding,
        logical_argument_count: usize,
        arguments: &[novarocks_functions::FunctionArgument],
        constraint: Option<&novarocks_functions::FunctionValueType>,
    ) -> Result<Arc<novarocks_functions::FunctionBindingSelection>, ContractLoweringError> {
        scalar_emission::select_canonical_request_with_constraint(
            &self.functions,
            self.control,
            &mut self.work,
            binding,
            logical_argument_count,
            arguments,
            constraint,
        )
    }

    /// Single and Partial author their own actual update channels. A Merge
    /// still requires a separate actual state-emission association.
    fn author_canonical_update_aggregate(
        &mut self,
        owner: NodeId,
        captured: &crate::binding::CapturedAggregateLogicalRequest,
        channels: &[LoweredOperationalChannel],
    ) -> Result<Arc<CanonicalAggregateOperationalRequest>, ContractLoweringError> {
        self.work.flush()?;
        let mut arguments = Vec::new();
        arguments
            .try_reserve_exact(channels.len())
            .map_err(|_| CompileControlError::ResourceExhausted)?;
        self.work.step()?;
        for channel in channels {
            arguments.push(channel.expression);
            self.work.step()?;
        }
        self.work.flush()?;
        let projection = project_emitted_call_arguments_observed(
            EmittedOperationalCall {
                expressions: super::unit_source::UnitDefinitions::from_draft(
                    &self.fragments[&self.current_fragment],
                    owner,
                ),
                pools: self.constant_emission.pools(),
                owner: ScalarUnitOwner::Node(owner),
                lambda_scope: None,
                kind: None,
                captured: CapturedOperationalSource::aggregate(captured),
                arguments: &arguments,
                channels,
            },
            self.control,
        )
        .map_err(ContractLoweringError::from);
        let operational = self.completed_specialization_result(projection)?;
        let selected = self.select_canonical_operational_request(
            captured.binding(),
            captured.request().logical_argument_count,
            &operational,
        )?;
        self.work.flush()?;
        // The enclosing caller admits these real retained loans and the Arc
        // allocation. This record is not a MEM grant or a fresh kernel proof.
        let canonical = Arc::new(CanonicalAggregateOperationalRequest {
            binding: captured.binding().clone(),
            identity: captured.logical_identity().clone(),
            arguments: operational,
            logical_count: captured.request().logical_argument_count,
            selected,
            result_constraint: captured.binding().result_constraint().cloned(),
        });
        self.work.step()?;
        self.work.flush()?;
        Ok(canonical)
    }

    fn author_canonical_writer_update(
        &mut self,
        captured: &crate::binding::CapturedAggregateLogicalRequest,
        input: ValueId,
    ) -> Result<Arc<CanonicalAggregateOperationalRequest>, ContractLoweringError> {
        let request = captured.request();
        let original = match request.arguments {
            [original] => Ok(original),
            _ => Err(invalid_write(
                "writer update lacks one original argument".into(),
            )),
        };
        self.work.step()?;
        let original = original?;
        let unary = request.logical_argument_count == 1;
        self.work.step()?;
        if !unary {
            return Err(invalid_write(
                "writer update is not an original unary request".into(),
            ));
        }
        self.work.flush()?;
        let actual = self.value_declared_type_in(self.current_fragment, input);
        self.work.step()?;
        let actual = actual?;
        self.work.flush()?;
        let projection = project_emitted_writer_value_observed(original, &actual, self.control)
            .map_err(ContractLoweringError::from);
        let arguments = self.completed_specialization_result(projection)?;
        let selected =
            self.select_canonical_operational_request(captured.binding(), 1, &arguments)?;
        self.work.flush()?;
        let canonical = Arc::new(CanonicalAggregateOperationalRequest {
            binding: captured.binding().clone(),
            identity: captured.logical_identity().clone(),
            arguments,
            logical_count: 1,
            selected,
            result_constraint: captured.binding().result_constraint().cloned(),
        });
        self.work.step()?;
        self.work.flush()?;
        Ok(canonical)
    }

    fn aggregate_operational_channel(
        &mut self,
        emitted: ExprId,
        ordinal: usize,
        captured: &crate::binding::CapturedAggregateLogicalRequest,
    ) -> Result<LoweredOperationalChannel, ContractLoweringError> {
        let original = captured.request().arguments.get(ordinal);
        self.work.step()?;
        let role = match original {
            Some(novarocks_functions::FunctionArgument::Value {
                constant: Some(_), ..
            }) => SqlOperationalChannelRole::CapturedConstant,
            Some(novarocks_functions::FunctionArgument::Value { constant: None, .. }) => {
                SqlOperationalChannelRole::ValueWithoutConstant
            }
            Some(novarocks_functions::FunctionArgument::Lambda { .. }) => {
                SqlOperationalChannelRole::Lambda
            }
            Some(novarocks_functions::FunctionArgument::CandidateGroup { .. }) | None => {
                return Err(ContractLoweringError::InvalidAggregate {
                    detail: "Single operational channel lacks its original capture ordinal",
                });
            }
        };
        self.work.step()?;
        Ok(LoweredOperationalChannel {
            expression: emitted,
            role,
        })
    }

    fn completed_specialization_result<T>(
        &mut self,
        outcome: Result<T, ContractLoweringError>,
    ) -> Result<T, ContractLoweringError> {
        scalar_emission::completed_specialization_result(&mut self.work, outcome)
    }

    /// Retain the original ordered emission association alongside its request.
    /// Source roles are authored by the original emission branch, not here.
    fn record_expression_source(
        &mut self,
        owner: NodeId,
        emitted: ExprId,
        captured: CapturedLogicalCallArguments,
        kind: SqlExpressionCallKind,
        channels: Box<[LoweredOperationalChannel]>,
        canonical_operational: Option<Arc<CanonicalCallOperationalRequest>>,
    ) -> Result<(), ContractLoweringError> {
        self.scalar_emission(owner).record_expression_source(
            emitted,
            captured,
            kind,
            channels,
            canonical_operational,
        )
    }

    fn lower_captured_scalar_argument(
        &mut self,
        owner: NodeId,
        argument: &TypedExpr,
        ordinal: usize,
        captured: &CapturedLogicalCallArguments,
        visible: &BTreeMap<ColumnId, ValueId>,
        expected: &FunctionArgumentType,
    ) -> Result<LoweredOperationalChannel, ContractLoweringError> {
        self.scalar_emission(owner)
            .lower_captured_scalar_argument(argument, ordinal, captured, visible, expected)
    }

    fn lower_captured_unbound_argument(
        &mut self,
        owner: NodeId,
        expression: &TypedExpr,
        ordinal: usize,
        captured: &CapturedLogicalCallArguments,
        visible: &BTreeMap<ColumnId, ValueId>,
    ) -> Result<LoweredOperationalChannel, ContractLoweringError> {
        self.scalar_emission(owner)
            .lower_captured_unbound_argument(expression, ordinal, captured, visible)
    }

    /// The original captured request decides presence, even when a Cast or
    /// Nested expression emits a constant. This does not inspect frozen shape.
    fn original_emission_channel(
        &mut self,
        expression: ExprId,
        ordinal: usize,
        captured: &CapturedLogicalCallArguments,
    ) -> Result<LoweredOperationalChannel, ContractLoweringError> {
        scalar_emission::original_emission_channel(&mut self.work, expression, ordinal, captured)
    }

    /// Admission includes the existing payload and retained request/role
    /// buffers together. This bounded reservation is not a separate wallet.
    fn reserve_call_channels(
        &mut self,
        count: usize,
    ) -> Result<Vec<LoweredOperationalChannel>, ContractLoweringError> {
        scalar_emission::reserve_call_channels(&mut self.work, count)
    }

    fn record_table_source(
        &mut self,
        emitted: NodeId,
        captured: CapturedLogicalCallArguments,
        arguments: Box<[ExprId]>,
        channels: Box<[LoweredOperationalChannel]>,
        canonical_operational: Arc<CanonicalCallOperationalRequest>,
    ) -> Result<(), ContractLoweringError> {
        self.work.flush()?;
        let same_count = arguments.len() == channels.len()
            && arguments.len() == captured.request().arguments.len();
        self.work.step()?;
        if !same_count {
            return Err(ContractLoweringError::InvalidTableFunction {
                detail: "recorded table channels differ from its original request".into(),
            });
        }
        for (argument, channel) in arguments.iter().zip(channels.iter()) {
            let same = *argument == channel.expression;
            self.work.step()?;
            if !same {
                return Err(ContractLoweringError::InvalidTableFunction {
                    detail: "recorded table channel differs from its original expression".into(),
                });
            }
        }
        let key = (self.current_fragment, emitted);
        let duplicate = self.call_sources.table_entries.contains_key(&key);
        self.work.step()?;
        if duplicate {
            return Err(ContractLoweringError::InvalidTableFunction {
                detail: "table source emission is duplicated".into(),
            });
        }
        self.call_sources.table_entries.insert(
            key,
            LoweredTableSourceEntry {
                canonical_operational,
                captured,
                arguments,
                channels,
            },
        );
        self.work.step()?;
        Ok(())
    }

    fn reserve_definition(&mut self, owner: NodeId) -> Result<ExprId, ContractLoweringError> {
        self.scalar_emission(owner).reserve_definition()
    }
    fn insert_definition(
        &mut self,
        owner: NodeId,
        scope: Option<ExprId>,
        ty: ValueType,
        kind: ContractExprKind,
    ) -> Result<ExprId, ContractLoweringError> {
        self.scalar_emission(owner)
            .insert_definition(scope, ty, kind)
    }
    fn add_unscoped_expression(
        &mut self,
        owner: NodeId,
        ty: ValueType,
        kind: ContractExprKind,
    ) -> Result<ExprId, ContractLoweringError> {
        self.scalar_emission(owner)
            .add_unscoped_expression(ty, kind)
    }
    fn root_definition(
        &mut self,
        owner: NodeId,
        definition: ExprId,
        demand: novarocks_scalar_types::EvaluationDemand,
        scope: novarocks_expression_types::RootScope,
    ) -> Result<novarocks_expression_types::RootOrdinal, ContractLoweringError> {
        self.scalar_emission(owner)
            .root_definition(definition, demand, scope)
    }

    /// Builds an expression in the scope that is open.
    ///
    /// An expression written inside a lambda body belongs to that lambda, not
    /// to the node: that is what lets a parameter reference resolve, and what
    /// keeps the body from reading a value the node has but the lambda does
    /// not.
    fn add_scoped_expression(
        &mut self,
        owner: NodeId,
        ty: ValueType,
        kind: ContractExprKind,
    ) -> Result<ExprId, ContractLoweringError> {
        self.scalar_emission(owner).add_scoped_expression(ty, kind)
    }

    /// A ROW built above a null-extending join has the field nullability
    /// of its actual arguments. Both projection and exchange publish that
    /// layout, preserving the declared names, domains and root allowance.
    fn projected_value_type(
        &mut self,
        declared: ValueType,
        actual: ValueType,
    ) -> Result<ValueType, ContractLoweringError> {
        if !matches!(declared.data_type(), DataType::Struct(_)) {
            return Ok(published_value_type(&declared, &actual));
        }
        if !declared.same_physical_binding_ignoring_nullability_observed(&actual, || {
            self.work.step().map_err(ContractLoweringError::from)
        })? {
            return Err(ContractLoweringError::ExpressionTypeMismatch {
                context: "Projected ROW".into(),
                expected: declared,
                actual,
            });
        }
        Ok(actual
            .with_nullable(declared.nullable() || actual.nullable())
            .expect("validated projected ROW root NULL contract"))
    }

    /// The type one already-defined value declares.
    fn value_declared_type(&mut self, value: ValueId) -> Result<ValueType, ContractLoweringError> {
        self.fragment_mut()
            .value(value)
            .map(|definition| definition.ty.clone())
            .ok_or(ContractLoweringError::IdentitySpaceExhausted("value"))
    }

    /// The type one already-lowered expression declares.
    fn expression_value_type(
        &mut self,
        owner: NodeId,
        expr: ExprId,
    ) -> Result<ValueType, ContractLoweringError> {
        self.scalar_emission(owner).expression_value_type(expr)
    }

    /// Lowers one expression as `target`.
    ///
    /// A NULL constant converts to a NULL of `target` without reading
    /// anything, so it is authored in that type where it stands, the way the
    /// analyzer's own typed NULL conversion does. Lowering it in its own type
    /// first and replacing it afterwards would leave that first definition in
    /// the fragment's arena with nothing reading it.
    fn lower_expression_as(
        &mut self,
        owner: NodeId,
        expression: &TypedExpr,
        visible: &BTreeMap<ColumnId, ValueId>,
        target: &ValueType,
        policy: novarocks_scalar_types::DecimalOverflowPolicy,
        cast_mode: Option<novarocks_scalar_types::TrinoCastMode>,
    ) -> Result<ExprId, ContractLoweringError> {
        self.scalar_emission(owner)
            .lower_expression_as(expression, visible, target, policy, cast_mode)
    }

    /// The type a NULL constant is lowered in, or `None` for any other
    /// expression.
    ///
    /// This is the type `lower_expression` would author it with: a syntax
    /// NULL admits null because it is one, and a checked constant keeps its
    /// own complete type.
    fn null_constant_type(
        &mut self,
        expression: &TypedExpr,
    ) -> Result<Option<ValueType>, ContractLoweringError> {
        scalar_emission::null_constant_type(self.control, &mut self.work, expression)
    }

    /// The same expression, compared as `target`.
    ///
    /// An expression that already has the type is returned as it is: a
    /// conversion that converts nothing is not written down. Any other
    /// conversion reads `expression`, so what the caller lowered stays
    /// reachable; a NULL constant that should simply take `target` is typed
    /// before it is lowered, by `lower_expression_as`.
    fn convert_expression_to(
        &mut self,
        owner: NodeId,
        expression: ExprId,
        target: &ValueType,
        policy: novarocks_scalar_types::DecimalOverflowPolicy,
        cast_mode: Option<novarocks_scalar_types::TrinoCastMode>,
    ) -> Result<ExprId, ContractLoweringError> {
        self.scalar_emission(owner)
            .convert_expression_to(expression, target, policy, cast_mode)
    }

    fn convert_expression_to_inner(
        &mut self,
        owner: NodeId,
        expression: ExprId,
        target: &ValueType,
        policy: novarocks_scalar_types::DecimalOverflowPolicy,
        cast_mode: Option<novarocks_scalar_types::TrinoCastMode>,
    ) -> Result<ExprId, ContractLoweringError> {
        self.scalar_emission(owner)
            .convert_expression_to_inner(expression, target, policy, cast_mode)
    }

    fn common_comparison_value_type(
        &mut self,
        left: &ValueType,
        right: &ValueType,
    ) -> Result<ValueType, ContractLoweringError> {
        scalar_emission::common_comparison_value_type(self.control, &mut self.work, left, right)
    }

    fn cast_expression_to(
        &mut self,
        owner: NodeId,
        expr: ExprId,
        target: &ValueType,
    ) -> Result<ExprId, ContractLoweringError> {
        self.scalar_emission(owner).cast_expression_to(expr, target)
    }

    fn lower_constant_expression(
        &mut self,
        owner: NodeId,
        value: &novarocks_constant_types::ConstantValue,
        ty: ValueType,
    ) -> Result<ExprId, ContractLoweringError> {
        self.scalar_emission(owner)
            .lower_constant_expression(value, ty)
    }

    // Scalar expressions and direct collection consumers share the original
    // backing-identity table and sparse pool allocator.
    fn register_constant_source(
        &mut self,
        value: &novarocks_constant_types::ConstantValue,
        ty: &ValueType,
    ) -> Result<novarocks_physical_plan::ConstantReference, ContractLoweringError> {
        self.constant_emission.register(value, ty, &mut self.work)
    }

    fn author_utf8_expression(
        &mut self,
        owner: NodeId,
        text: &str,
    ) -> Result<ExprId, ContractLoweringError> {
        self.scalar_emission(owner).author_utf8_expression(text)
    }

    fn author_literal_expression(
        &mut self,
        owner: NodeId,
        literal: &LiteralValue,
        ty: ValueType,
    ) -> Result<ExprId, ContractLoweringError> {
        self.scalar_emission(owner)
            .author_literal_expression(literal, ty)
    }

    /// The same original factory result can be retained by a canonical call
    /// emitter. It is never recreated from a later constant expression.
    fn author_literal_expression_with_source(
        &mut self,
        owner: NodeId,
        literal: &LiteralValue,
        ty: ValueType,
    ) -> Result<(ExprId, novarocks_constant_types::ConstantValue), ContractLoweringError> {
        self.scalar_emission(owner)
            .author_literal_expression_with_source(literal, ty)
    }

    fn lower_literal_expression(
        &mut self,
        owner: NodeId,
        literal: &LiteralValue,
        expression: &TypedExpr,
    ) -> Result<ExprId, ContractLoweringError> {
        self.scalar_emission(owner)
            .lower_literal_expression(literal, expression)
    }
}

/// One lambda being lowered: its expression identity, and the ordinal each
/// of its parameters is bound at.
struct LoweringLambdaScope {
    lambda: ExprId,
    /// Analyzer slot id of each parameter, in declaration order.
    parameter_slots: Vec<i32>,
    /// The type each parameter is declared with, in the plan's vocabulary.
    parameter_types: Vec<ValueType>,
}

fn is_singleton(node: &LoweredNode) -> bool {
    node.properties.distribution == Distribution::Singleton
        && node.properties.row_multiplicity == RowMultiplicity::SingleCopy
}

struct LoweredNode {
    fragment: FragmentId,
    node: NodeId,
    output: Box<[ValueId]>,
    columns: BTreeMap<ColumnId, ValueId>,
    properties: PhysicalProperties,
    display_names: Box<[String]>,
}

struct LoweredChangeStreamWriters {
    writers: Vec<LoweredNode>,
    target_ordinals: Box<[WriteTargetOrdinal]>,
    summary: (FragmentId, novarocks_physical_plan::SummaryOutput),
}

struct PendingPositionGroup {
    fragment: FragmentId,
    group: novarocks_connector_types::ConnectorMutationContributionGroupId,
    scheme: HashPartitionScheme,
    routes: Vec<(NodeId, PositionShardInput)>,
    writer: SqlWritePlanInput,
}

struct LoweredWriterRelation {
    schema: WriterRelationSchema,
    output: Box<[ValueId]>,
    values_by_slot: BTreeMap<u32, ValueId>,
}

struct JoinOutputRequest<'a> {
    mark_column: Option<ColumnId>,
    kind: ContractJoinKind,
    requested: &'a [OutputColumn],
    left: &'a LoweredNode,
    left_columns: &'a [OutputColumn],
    right: &'a LoweredNode,
    right_columns: &'a [OutputColumn],
}

struct JoinOutput {
    output: Box<[ValueId]>,
    columns: BTreeMap<ColumnId, ValueId>,
    null_extended: Box<[ValueId]>,
}

struct LoweredWindowCall {
    binding: novarocks_expression_types::BoundFunction,
    distinct: bool,
    arguments: Box<[RootOrdinal]>,
    order_by: Box<[SortExpr]>,
    frame: Option<ContractWindowFrame>,
    ignore_nulls: bool,
    aggregate_binding: Option<Box<AggregateBinding>>,
    source: LoweredWindowSourceEntry,
}
impl LoweredWindowCall {
    fn into_call(self, output: ValueId) -> (WindowCallSpec, LoweredWindowSourceEntry) {
        (
            WindowCallSpec {
                binding: self.binding,
                distinct: self.distinct,
                arguments: self.arguments,
                order_by: self.order_by,
                frame: self.frame,
                ignore_nulls: self.ignore_nulls,
                aggregate_binding: self.aggregate_binding,
                output,
            },
            self.source,
        )
    }
}

#[derive(Clone, Copy)]
enum NullableEmission {
    Definition {
        node: NodeId,
        definition: ExprId,
    },
    Window {
        site: novarocks_physical_plan::PhysicalCallSite,
    },
}
#[derive(Default)]
struct NullableConstructionOrder {
    events: Vec<NullableEmission>,
}

#[derive(Clone, Copy)]
struct TopNWindow {
    limit: u64,
    offset: u64,
    with_ties: bool,
}

struct LoweredOrdering {
    expressions: Box<[SortExpr]>,
    properties: Box<[OrderingKey]>,
}

struct HashJoinRequirement<'a> {
    kind: ContractJoinKind,
    build_side: ContractJoinSide,
    distribution: ContractJoinDistribution,
    left: &'a LoweredNode,
    right: &'a LoweredNode,
    left_keys: &'a [Option<ValueId>],
    right_keys: &'a [Option<ValueId>],
}

enum ExchangeLayout {
    Gather,
    OrderedGather,
    Broadcast,
    RoundRobin,
    ConditionalKey {
        applies: ColumnId,
        keys: Box<[ColumnId]>,
        scheme: HashPartitionScheme,
    },
    Hash {
        keys: Box<[ColumnId]>,
        scheme: HashPartitionScheme,
    },
}

fn redistribute_input<'a>(
    plan: &'a PhysicalPlanNode,
    redistribute: &crate::planner::physical::RedistributeNode,
) -> Result<&'a PhysicalPlanNode, ContractLoweringError> {
    expect_children(plan, 1)?;
    let input = &plan.children[0];
    require_output_shape(
        "Redistribute",
        &plan.output_columns,
        &redistribute.output_columns,
    )?;
    require_passthrough_shape("Redistribute", &plan.output_columns, input)?;
    Ok(input)
}

fn exchange_partitioning(
    layout: ExchangeLayout,
    source_columns: &BTreeMap<ColumnId, ValueId>,
    destination_columns: &BTreeMap<ColumnId, ValueId>,
) -> Result<EdgePartitioning, ContractLoweringError> {
    let (source_distribution, destination_distribution, destination_multiplicity) = match layout {
        ExchangeLayout::Gather | ExchangeLayout::OrderedGather => (
            Distribution::Singleton,
            Distribution::Singleton,
            RowMultiplicity::SingleCopy,
        ),
        ExchangeLayout::Broadcast => (
            Distribution::Broadcast,
            Distribution::Broadcast,
            RowMultiplicity::Replicated,
        ),
        ExchangeLayout::RoundRobin => (
            Distribution::RoundRobin,
            Distribution::RoundRobin,
            RowMultiplicity::SingleCopy,
        ),
        ExchangeLayout::ConditionalKey {
            applies,
            keys,
            scheme,
        } => {
            let source_applies = source_columns
                .get(&applies)
                .copied()
                .ok_or(ContractLoweringError::UnknownColumnReference(applies))?;
            let destination_applies = destination_columns
                .get(&applies)
                .copied()
                .ok_or(ContractLoweringError::UnknownColumnReference(applies))?;
            let source_keys = keys
                .iter()
                .map(|column| {
                    source_columns
                        .get(column)
                        .copied()
                        .ok_or(ContractLoweringError::UnknownColumnReference(*column))
                })
                .collect::<Result<Box<[_]>, _>>()?;
            let destination_keys = keys
                .iter()
                .map(|column| {
                    destination_columns
                        .get(column)
                        .copied()
                        .ok_or(ContractLoweringError::UnknownColumnReference(*column))
                })
                .collect::<Result<Box<[_]>, _>>()?;
            (
                Distribution::ConditionalKey {
                    applies: source_applies,
                    keys: source_keys,
                    scheme: scheme.clone(),
                },
                Distribution::ConditionalKey {
                    applies: destination_applies,
                    keys: destination_keys,
                    scheme,
                },
                RowMultiplicity::SingleCopy,
            )
        }
        ExchangeLayout::Hash { keys, scheme } => {
            let source_keys = keys
                .iter()
                .map(|column| {
                    source_columns
                        .get(column)
                        .copied()
                        .ok_or(ContractLoweringError::UnknownColumnReference(*column))
                })
                .collect::<Result<Box<[_]>, _>>()?;
            let destination_keys = keys
                .iter()
                .map(|column| {
                    destination_columns
                        .get(column)
                        .copied()
                        .ok_or(ContractLoweringError::UnknownColumnReference(*column))
                })
                .collect::<Result<Box<[_]>, _>>()?;
            (
                Distribution::Hash {
                    keys: source_keys,
                    scheme: scheme.clone(),
                },
                Distribution::Hash {
                    keys: destination_keys,
                    scheme,
                },
                RowMultiplicity::SingleCopy,
            )
        }
    };
    Ok(EdgePartitioning {
        source: source_distribution,
        source_multiplicity: RowMultiplicity::SingleCopy,
        destination: destination_distribution,
        destination_multiplicity,
        routing_only: Box::default(),
    })
}

#[derive(Clone, Debug, Eq, PartialEq)]
enum ConnectorPartitionDefinition {
    Hash(ConnectorHashPartitionScheme),
    Bucket(ConnectorBucketPartitionScheme),
}

/// The fixed prefix is a closed SPI purpose. Every auxiliary column borrows
/// the original complete declaration; no Arrow field authors its domain.
fn writer_multiplex_value(
    schema: &novarocks_connector_api::connector::write_stack::WriterMultiplexSchema,
    ordinal: usize,
    control: &dyn PureCompileControl,
) -> Result<ValueType, ContractLoweringError> {
    use novarocks_connector_api::connector::write_stack::{
        WRITE_RELATION_COLUMN_COUNT, WRITE_RELATION_FRAGMENT_COLUMN, WRITE_RELATION_KIND_COLUMN,
        WRITE_RELATION_ROW_COUNT_COLUMN, WRITE_RELATION_TARGET_COLUMN,
    };
    control.checkpoint(CompilePhase::LowerProgram, 0)?;
    if ordinal < WRITE_RELATION_COLUMN_COUNT {
        let (name, ty, nullable) = match ordinal {
            0 => (WRITE_RELATION_KIND_COLUMN, DataType::Int8, false),
            1 => (WRITE_RELATION_TARGET_COLUMN, DataType::Int32, false),
            2 => (WRITE_RELATION_ROW_COUNT_COLUMN, DataType::Int64, true),
            3 => (WRITE_RELATION_FRAGMENT_COLUMN, DataType::Binary, true),
            _ => unreachable!(),
        };
        let field = schema.arrow_schema().field(ordinal);
        if field.name() != name || field.data_type() != &ty || field.is_nullable() != nullable {
            return Err(invalid_write(
                "writer fixed prefix differs from its protocol purpose".into(),
            ));
        }
        control.checkpoint(CompilePhase::LowerProgram, 1)?;
        return Ok(ValueType::new(ty, nullable));
    }
    let channel = schema
        .auxiliary_channels()
        .get(ordinal - WRITE_RELATION_COLUMN_COUNT)
        .ok_or_else(|| invalid_write("writer auxiliary declaration ordinal is absent".into()))?;
    channel.value_type().clone_observed(|| {
        control
            .checkpoint(CompilePhase::LowerProgram, 1)
            .map_err(ContractLoweringError::from)
    })
}

fn writer_import_schema(
    auxiliary: &WriterAuxiliaryPlan,
    values: &[ValueId],
    control: &dyn PureCompileControl,
) -> Result<WriterRelationSchema, ContractLoweringError> {
    let fields = auxiliary.schema().arrow_schema();
    if fields.fields().len() != values.len() {
        return Err(invalid_write("writer import schema arity differs".into()));
    }
    Ok(WriterRelationSchema {
        revision: auxiliary.schema().contract_version(),
        fields: fields
            .fields()
            .iter()
            .zip(values)
            .enumerate()
            .map(|(index, (field, value))| {
                Ok(WriterRelationField {
                    value: *value,
                    name: field.name().clone().into_boxed_str(),
                    ty: writer_multiplex_value(auxiliary.schema(), index, control)?,
                    role: match index {
                        0 => WriterRelationFieldRole::Kind,
                        1 => WriterRelationFieldRole::TargetOrdinal,
                        2 => WriterRelationFieldRole::RowCount,
                        3 => WriterRelationFieldRole::CommitFragment,
                        _ => WriterRelationFieldRole::Auxiliary,
                    },
                })
            })
            .collect::<Result<Vec<_>, ContractLoweringError>>()?
            .into_boxed_slice(),
    })
}

fn lower_writer_aggregate_binding(
    resolved: &novarocks_functions::ResolvedFunctionBinding,
    phase: AggregatePhase,
) -> Result<AggregateBinding, ContractLoweringError> {
    lower_writer_aggregate_binding_from_selection(resolved, &resolved.selected, phase)
}

fn lower_writer_aggregate_binding_from_selection(
    resolved: &novarocks_functions::ResolvedFunctionBinding,
    selected: &novarocks_functions::FunctionBindingSelection,
    phase: AggregatePhase,
) -> Result<AggregateBinding, ContractLoweringError> {
    if resolved.kind != novarocks_physical_plan::FunctionKind::Aggregate
        || resolved.logical_argument_count != 1
    {
        return Err(invalid_write(
            "writer aggregate binding is not an exact unary aggregate".into(),
        ));
    }
    let novarocks_functions::FunctionResultType::Scalar(result) = &selected.result_type else {
        return Err(invalid_write("writer aggregate returns a relation".into()));
    };
    let aggregate = selected
        .aggregate
        .as_ref()
        .ok_or_else(|| invalid_write("writer aggregate has no state contract".into()))?;
    Ok(AggregateBinding {
        function: bound_function_from_selection(resolved, selected, result),
        phase,
        logical_argument_count: 1,
        merge_state: Some(novarocks_physical_plan::AggregateMergeBinding {
            state_interpretation: None,
            state_argument_contract: aggregate.state_argument_contract,
            intermediate_type: aggregate.intermediate_type.clone(),
            state_format: aggregate.state_format.clone(),
        }),
    })
}

fn writer_aggregate_result_type(
    resolved: &novarocks_functions::ResolvedFunctionBinding,
) -> Result<ValueType, ContractLoweringError> {
    match &resolved.selected.result_type {
        novarocks_functions::FunctionResultType::Scalar(result) => Ok(result.clone()),
        novarocks_functions::FunctionResultType::Relation(_) => {
            Err(invalid_write("writer aggregate returns a relation".into()))
        }
    }
}

fn invalid_write(detail: String) -> ContractLoweringError {
    ContractLoweringError::InvalidWrite { detail }
}

fn mv_rewrite_provenance_annotation(
    selection: &crate::planner::payload::MvRewriteSelection,
) -> Result<Box<str>, ContractLoweringError> {
    let publication_id =
        selection
            .publication_id()
            .ok_or(ContractLoweringError::MissingPlannerFact {
                node: "Scan",
                fact: "MV rewrite publication identity",
            })?;
    let definition_fingerprint =
        selection
            .definition_fingerprint()
            .ok_or(ContractLoweringError::MissingPlannerFact {
                node: "Scan",
                fact: "MV rewrite definition fingerprint",
            })?;
    let publication_state_digest = mv_rewrite_publication_state_digest(selection)?;
    Ok(format!(
        "v2;publication_id={};definition_fingerprint={};publication_state_digest={}",
        hex_bytes(&publication_id),
        hex_bytes(&definition_fingerprint),
        hex_bytes(&publication_state_digest)
    )
    .into_boxed_str())
}

fn mv_rewrite_publication_state_digest(
    selection: &crate::planner::payload::MvRewriteSelection,
) -> Result<[u8; 32], ContractLoweringError> {
    let target =
        selection
            .publication_target()
            .ok_or(ContractLoweringError::MissingPlannerFact {
                node: "Scan",
                fact: "MV rewrite publication target revision",
            })?;
    if selection.publication_inputs().is_empty() {
        return Err(ContractLoweringError::MissingPlannerFact {
            node: "Scan",
            fact: "MV rewrite publication input revisions",
        });
    }

    let mut digest = Sha256::new();
    update_digest_part(
        &mut digest,
        b"novarocks.mv-rewrite-publication-provenance.v2",
    );
    for (fact, revision) in [
        (
            "MV rewrite definition revision",
            selection.definition_revision(),
        ),
        (
            "MV rewrite interpretation revision",
            selection.interpretation_revision(),
        ),
    ] {
        update_digest_part(
            &mut digest,
            &revision.ok_or(ContractLoweringError::MissingPlannerFact { node: "Scan", fact })?,
        );
    }
    update_digest_part(
        &mut digest,
        selection
            .publication_provenance()
            .ok_or(ContractLoweringError::MissingPlannerFact {
                node: "Scan",
                fact: "MV rewrite publication provenance",
            })?
            .as_bytes(),
    );
    update_digest_part(
        &mut digest,
        &(selection.publication_inputs().len() as u64).to_be_bytes(),
    );
    for input in selection.publication_inputs() {
        update_digest_part(&mut digest, &input.occurrence_id().get().to_be_bytes());
        update_mv_publication_relation_digest(&mut digest, b"input", input.relation());
    }
    update_mv_publication_relation_digest(&mut digest, b"target", target);
    Ok(digest.finalize().into())
}

fn update_mv_publication_relation_digest(
    digest: &mut Sha256,
    role: &[u8],
    relation: &crate::compiler::SqlMvRewritePublicationRelation,
) {
    update_digest_part(digest, role);
    update_digest_part(digest, relation.table_fqn().as_bytes());
    update_mv_semantic_fact_digest(digest, relation.revision().object_identity());
    update_mv_semantic_fact_digest(digest, relation.revision().data_version());
}

fn update_mv_semantic_fact_digest(
    digest: &mut Sha256,
    fact: &novarocks_connector_types::ConnectorSemanticFact,
) {
    update_digest_part(digest, fact.connector().as_str().as_bytes());
    update_digest_part(digest, fact.format().as_bytes());
    update_digest_part(digest, &fact.version().to_be_bytes());
    update_digest_part(digest, fact.value());
}

fn update_digest_part(digest: &mut Sha256, value: &[u8]) {
    digest.update((value.len() as u64).to_be_bytes());
    digest.update(value);
}

fn hex_bytes(bytes: &[u8]) -> String {
    use std::fmt::Write as _;

    let mut encoded = String::with_capacity(bytes.len().saturating_mul(2));
    for byte in bytes {
        write!(&mut encoded, "{byte:02x}").expect("writing to a String cannot fail");
    }
    encoded
}

fn connector_partition_identity_digest(
    label: &[u8],
    version: PlanVersionId,
    read: &ConnectorReadReference,
    tokens: &[&[u8]],
) -> [u8; 32] {
    let relation_kind = match read.relation.kind() {
        ConnectorReadRelationKind::Table => b"table".as_slice(),
        ConnectorReadRelationKind::TableFunction => b"table-function".as_slice(),
        ConnectorReadRelationKind::ChangeWindow => b"change-window".as_slice(),
        ConnectorReadRelationKind::SystemTable => b"system-table".as_slice(),
        ConnectorReadRelationKind::MergeTable => b"merge-table".as_slice(),
    };
    let catalog_version = read.binding.catalog_handle().version();
    let mut parts = vec![
        b"connector".as_slice(),
        read.binding.connector_name().as_str().as_bytes(),
        read.binding
            .catalog_handle()
            .catalog_name()
            .as_str()
            .as_bytes(),
        catalog_version.as_bytes(),
        relation_kind,
    ];
    parts.extend_from_slice(tokens);
    partition_identity_digest(label, version, &parts)
}

fn partition_identity_digest(label: &[u8], version: PlanVersionId, parts: &[&[u8]]) -> [u8; 32] {
    let mut digest = Sha256::new();
    for part in std::iter::once(label)
        .chain(std::iter::once(version.as_bytes().as_slice()))
        .chain(parts.iter().copied())
    {
        digest.update((part.len() as u64).to_be_bytes());
        digest.update(part);
    }
    digest.finalize().into()
}

fn result_fields(
    plan: &PhysicalPlanNode,
    values: &[ValueId],
    types: &[ValueType],
    display_names: &[String],
    control: &dyn PureCompileControl,
) -> Result<Box<[ResultField]>, ContractLoweringError> {
    let mut work = CompileCheckpoints::try_new(control, CompilePhase::LowerProgram)?;
    let result = result_fields_with(plan, values, types, display_names, &mut work);
    if matches!(&result, Err(ContractLoweringError::Control(_))) {
        return result;
    }
    work.finish()?;
    result
}

fn result_fields_with(
    plan: &PhysicalPlanNode,
    values: &[ValueId],
    types: &[ValueType],
    display_names: &[String],
    work: &mut CompileCheckpoints<'_>,
) -> Result<Box<[ResultField]>, ContractLoweringError> {
    let columns = &plan.output_columns;
    if columns.len() != values.len() {
        return Err(ContractLoweringError::ArityMismatch {
            context: "result port",
            expected: columns.len(),
            actual: values.len(),
        });
    }
    if columns.len() != display_names.len() {
        return Err(ContractLoweringError::ArityMismatch {
            context: "result field names",
            expected: columns.len(),
            actual: display_names.len(),
        });
    }
    let identities = result_field_identities(plan, work)?;
    if columns.len() != types.len() {
        return Err(ContractLoweringError::ArityMismatch {
            context: "result field types",
            expected: columns.len(),
            actual: types.len(),
        });
    }
    Ok(columns
        .iter()
        .zip(values.iter().zip(display_names))
        .zip(types)
        .enumerate()
        .map(|(ordinal, ((column, (value, _display_name)), ty))| {
            work.step()?;
            let identity = identities.as_ref().and_then(|items| items.get(ordinal));
            let name = identity
                .map(|identity| identity.name.as_str())
                .unwrap_or(&column.name);
            // An alias is a name the statement gave the field. A display name
            // that is this same column said with the relation it came from is
            // not one: `SELECT id FROM t1` delivers `id`, however the plan
            // reaches it.
            // An alias is a name the statement gave this field, which is what
            // the projection at the root of the plan records. A display name
            // is what the column is called wherever it is read, and a
            // statement that aliased nothing still has one.
            let alias = identity.and_then(|identity| identity.alias.as_deref());
            Ok(ResultField {
                domain: novarocks_physical_plan::ResultValueDomain::from_logical_type(
                    ty.logical_type(),
                ),
                name: name.into(),
                alias: alias.map(Into::into),
                value: *value,
                ty: ty.clone(),
            })
        })
        .collect::<Result<Vec<_>, ContractLoweringError>>()?
        .into_boxed_slice())
}

struct ResultFieldIdentity {
    name: String,
    alias: Option<String>,
}

// Names and aliases describe result labels. They are never value identity.
fn result_field_identities(
    plan: &PhysicalPlanNode,
    work: &mut CompileCheckpoints<'_>,
) -> Result<Option<Vec<ResultFieldIdentity>>, ContractLoweringError> {
    work.step()?;
    if let PhysicalPlanKind::Project(project) = &plan.kind {
        let mut identities = Vec::with_capacity(project.items.len());
        for item in &project.items {
            work.step()?;
            work.flush()?;
            let name =
                crate::analysis::expr_display::typed_expr_display_name(&item.expr, work.control())
                    .map_err(result_label_error)?;
            let alias = (name != item.output_name).then(|| item.output_name.clone());
            identities.push(ResultFieldIdentity { name, alias });
        }
        return Ok(Some(identities));
    }
    let passthrough_child = if plan.children.len() == 1 {
        plan.children.first()
    } else if matches!(&plan.kind, PhysicalPlanKind::CTEAnchor(_)) {
        plan.children.get(1)
    } else {
        None
    };
    let Some(passthrough_child) = passthrough_child else {
        return Ok(None);
    };
    if passthrough_child.output_columns.len() != plan.output_columns.len() {
        return Ok(None);
    }
    for (child, output) in passthrough_child
        .output_columns
        .iter()
        .zip(&plan.output_columns)
    {
        work.step()?;
        if child.column_id != output.column_id {
            return Ok(None);
        }
    }
    result_field_identities(passthrough_child, work)
}

fn result_label_error(error: crate::compiler::SqlCompileError) -> ContractLoweringError {
    typed_expression_error("result label", error)
}

fn typed_expression_error(
    kind: &'static str,
    error: crate::compiler::SqlCompileError,
) -> ContractLoweringError {
    use crate::compiler::SqlCompileError;
    match error {
        SqlCompileError::Cancelled => {
            ContractLoweringError::Control(CompileControlError::Cancelled)
        }
        SqlCompileError::DeadlineExceeded => {
            ContractLoweringError::Control(CompileControlError::DeadlineExceeded)
        }
        SqlCompileError::ResourceExhausted => {
            ContractLoweringError::Control(CompileControlError::ResourceExhausted)
        }
        error => ContractLoweringError::InvalidLiteral {
            kind,
            detail: error.to_string(),
        },
    }
}

fn singleton_properties() -> PhysicalProperties {
    PhysicalProperties {
        local: novarocks_physical_plan::LocalLayout::Unknown,
        distribution: Distribution::Singleton,
        row_multiplicity: RowMultiplicity::SingleCopy,
        ordering: Box::default(),
    }
}

fn find_output_column(columns: &[OutputColumn], id: ColumnId) -> Option<&OutputColumn> {
    columns.iter().find(|column| column.column_id == id)
}

fn merge_visible_columns(
    node: &'static str,
    left: &BTreeMap<ColumnId, ValueId>,
    right: &BTreeMap<ColumnId, ValueId>,
) -> Result<BTreeMap<ColumnId, ValueId>, ContractLoweringError> {
    let mut visible = left.clone();
    for (column, value) in right {
        if visible.insert(*column, *value).is_some() {
            return Err(ContractLoweringError::AmbiguousInputColumn {
                node,
                column: *column,
            });
        }
    }
    Ok(visible)
}

fn require_same_fragment(
    node: &'static str,
    left: &LoweredNode,
    right: &LoweredNode,
) -> Result<(), ContractLoweringError> {
    if left.fragment == right.fragment {
        Ok(())
    } else {
        Err(ContractLoweringError::UnexpectedFragment {
            node,
            expected: left.fragment,
            actual: right.fragment,
        })
    }
}

fn require_no_partition_expressions(
    mode: &'static str,
    expressions: &[TypedExpr],
) -> Result<(), ContractLoweringError> {
    if expressions.is_empty() {
        Ok(())
    } else {
        Err(ContractLoweringError::InvalidPartitionExpressions {
            node: "Redistribute",
            detail: match mode {
                "Gather" => "gather carries partition expressions",
                "Broadcast" => "broadcast carries partition expressions",
                _ => "non-hash exchange carries partition expressions",
            },
        })
    }
}

fn resolve_hash_join_distribution(
    join: &crate::planner::physical::PhysicalHashJoinNode,
) -> Result<ContractJoinDistribution, ContractLoweringError> {
    let distribution = match join.distribution {
        SqlJoinDistribution::Unknown => {
            return Err(ContractLoweringError::MissingPlannerFact {
                node: "HashJoin",
                fact: "exact distribution mode",
            });
        }
        SqlJoinDistribution::Shuffle => ContractJoinDistribution::Partitioned,
        SqlJoinDistribution::Broadcast => ContractJoinDistribution::BroadcastBuild,
        SqlJoinDistribution::Colocate => ContractJoinDistribution::Colocated,
        SqlJoinDistribution::Singleton => ContractJoinDistribution::Singleton,
    };
    let execution_distribution = join.execution_mode.map(|mode| match mode {
        JoinExecutionMode::Broadcast => ContractJoinDistribution::BroadcastBuild,
        JoinExecutionMode::Partitioned => ContractJoinDistribution::Partitioned,
        JoinExecutionMode::Colocate => ContractJoinDistribution::Colocated,
        JoinExecutionMode::Singleton => ContractJoinDistribution::Singleton,
    });
    if execution_distribution.is_some_and(|actual| actual != distribution) {
        return Err(ContractLoweringError::InvalidJoin {
            node: "HashJoin",
            detail: "planner distribution and execution mode disagree",
        });
    }
    Ok(distribution)
}

fn direct_join_key_value(expression: &TypedExpr, input: &LoweredNode) -> Option<ValueId> {
    identity_column_ref(expression).and_then(|column| input.columns.get(&column).copied())
}

fn hash_join_required_inputs(
    requirement: HashJoinRequirement<'_>,
) -> Result<Box<[PhysicalProperties]>, ContractLoweringError> {
    let HashJoinRequirement {
        kind,
        build_side,
        distribution,
        left,
        right,
        left_keys,
        right_keys,
    } = requirement;
    let exact_keys = |side: &'static str, keys: &[Option<ValueId>]| {
        keys.iter()
            .copied()
            .collect::<Option<Vec<_>>>()
            .ok_or(ContractLoweringError::InvalidJoin {
                node: "HashJoin",
                detail: match side {
                    "left" => "left partition key is not an exact input value",
                    _ => "right partition key is not an exact input value",
                },
            })
    };
    let requirement = |input: &LoweredNode, multiplicity| PhysicalProperties {
        local: novarocks_physical_plan::LocalLayout::Unknown,
        distribution: input.properties.distribution.clone(),
        row_multiplicity: multiplicity,
        ordering: Box::default(),
    };

    match distribution {
        ContractJoinDistribution::BroadcastBuild => {
            // An exchange establishes replication. Deterministic projects
            // and filters can preserve it above that exchange, so the join
            // consumes the exact lowered properties rather than its spelling.
            if !kind.build_side_can_be_broadcast(build_side) {
                return Err(ContractLoweringError::InvalidJoin {
                    node: "HashJoin",
                    detail: "broadcast build would duplicate build-side output rows",
                });
            }
            let (left_multiplicity, right_multiplicity) = match build_side {
                ContractJoinSide::Left => {
                    if left.properties.distribution != Distribution::Broadcast
                        || left.properties.row_multiplicity != RowMultiplicity::Replicated
                        || right.properties.row_multiplicity != RowMultiplicity::SingleCopy
                    {
                        return Err(ContractLoweringError::PropertyRequirementUnsatisfied {
                            node: "HashJoin",
                            detail: "left build is not explicitly broadcast over a single-copy probe",
                        });
                    }
                    (RowMultiplicity::Replicated, RowMultiplicity::SingleCopy)
                }
                ContractJoinSide::Right => {
                    if right.properties.distribution != Distribution::Broadcast
                        || right.properties.row_multiplicity != RowMultiplicity::Replicated
                        || left.properties.row_multiplicity != RowMultiplicity::SingleCopy
                    {
                        return Err(ContractLoweringError::PropertyRequirementUnsatisfied {
                            node: "HashJoin",
                            detail: "right build is not explicitly broadcast over a single-copy probe",
                        });
                    }
                    (RowMultiplicity::SingleCopy, RowMultiplicity::Replicated)
                }
            };
            Ok(Box::from([
                requirement(left, left_multiplicity),
                requirement(right, right_multiplicity),
            ]))
        }
        ContractJoinDistribution::Partitioned => {
            // What a partitioned join needs is that both inputs are already
            // hash-partitioned on its keys under one scheme, which is what
            // the properties below state. An exchange is how an input most
            // often gets there, not what the join requires: two aggregated
            // subqueries joined on the key they grouped by arrive already
            // co-partitioned, and a colocated join is checked the same way.
            let left_keys = exact_keys("left", left_keys)?;
            let right_keys = exact_keys("right", right_keys)?;
            let (
                Distribution::Hash {
                    keys: actual_left,
                    scheme: left_scheme,
                },
                Distribution::Hash {
                    keys: actual_right,
                    scheme: right_scheme,
                },
            ) = (
                &left.properties.distribution,
                &right.properties.distribution,
            )
            else {
                return Err(ContractLoweringError::PropertyRequirementUnsatisfied {
                    node: "HashJoin",
                    detail: "partitioned inputs do not carry exact hash distributions",
                });
            };
            if left.properties.row_multiplicity != RowMultiplicity::SingleCopy
                || right.properties.row_multiplicity != RowMultiplicity::SingleCopy
                || left_scheme != right_scheme
                || actual_left.as_ref() != left_keys
                || actual_right.as_ref() != right_keys
            {
                return Err(ContractLoweringError::PropertyRequirementUnsatisfied {
                    node: "HashJoin",
                    detail: "partitioned inputs do not share one exact key-aligned hash scheme",
                });
            }
            Ok(Box::from([
                requirement(left, RowMultiplicity::SingleCopy),
                requirement(right, RowMultiplicity::SingleCopy),
            ]))
        }
        ContractJoinDistribution::Colocated => {
            let left_keys = exact_keys("left", left_keys)?;
            let right_keys = exact_keys("right", right_keys)?;
            let (
                Distribution::BucketShuffle {
                    keys: actual_left,
                    scheme: left_scheme,
                },
                Distribution::BucketShuffle {
                    keys: actual_right,
                    scheme: right_scheme,
                },
            ) = (
                &left.properties.distribution,
                &right.properties.distribution,
            )
            else {
                return Err(ContractLoweringError::MissingPlannerFact {
                    node: "HashJoin",
                    fact: "matching key-aligned bucket partition schemes on both inputs",
                });
            };
            if left.properties.row_multiplicity != RowMultiplicity::SingleCopy
                || right.properties.row_multiplicity != RowMultiplicity::SingleCopy
                || left_scheme != right_scheme
                || actual_left.as_ref() != left_keys
                || actual_right.as_ref() != right_keys
            {
                return Err(ContractLoweringError::InvalidJoin {
                    node: "HashJoin",
                    detail: "colocated inputs have different bucket spaces or misaligned keys",
                });
            }
            Ok(Box::from([
                requirement(left, RowMultiplicity::SingleCopy),
                requirement(right, RowMultiplicity::SingleCopy),
            ]))
        }
        ContractJoinDistribution::Singleton => {
            if left.properties.distribution != Distribution::Singleton
                || right.properties.distribution != Distribution::Singleton
                || left.properties.row_multiplicity != RowMultiplicity::SingleCopy
                || right.properties.row_multiplicity != RowMultiplicity::SingleCopy
            {
                return Err(ContractLoweringError::PropertyRequirementUnsatisfied {
                    node: "HashJoin",
                    detail: "singleton inputs are not both single-copy singleton streams",
                });
            }
            Ok(Box::from([
                requirement(left, RowMultiplicity::SingleCopy),
                requirement(right, RowMultiplicity::SingleCopy),
            ]))
        }
    }
}

/// A partition key can be renamed only by a comparison executed by this
/// join. Keep the original partition space and every position, in order.
fn bind_join_distribution(
    join: &crate::planner::physical::PhysicalHashJoinNode,
    mut inherited: Distribution,
    output: &[ValueId],
    columns: &BTreeMap<ColumnId, ValueId>,
    left: &[Option<ValueId>],
    right: &[Option<ValueId>],
) -> Result<Distribution, ContractLoweringError> {
    if join.join_type == crate::common::JoinKind::Inner
        && let Distribution::Hash { keys, scheme } = &mut inherited
    {
        let (probe, build) = match join.build_side {
            PhysicalHashJoinBuildSide::Right => (left, right),
            PhysicalHashJoinBuildSide::Left => (right, left),
        };
        for key in keys.iter_mut() {
            if output.contains(key) {
                continue;
            }
            let replacement =
                join.condition
                    .keys()
                    .iter()
                    .enumerate()
                    .find_map(|(i, comparison)| {
                        let candidate = build[i]?;
                        (probe[i] == Some(*key)
                            && output.contains(&candidate)
                            && !comparison.facts.has_private_columns()
                            && novarocks_physical_plan::join_partition_keys_interchangeable(
                                scheme.definition.algorithm,
                                comparison.match_relation,
                                comparison.null_safe,
                                &comparison.left.value_type,
                                &comparison.right.value_type,
                            ))
                        .then_some(candidate)
                    });
            if let Some(replacement) = replacement {
                *key = replacement;
            }
        }
    }
    let result = novarocks_physical_plan::retain_join_distribution_keys(inherited, output);
    if let Some(promised) = &join.output_hash_keys {
        let matches = match &result {
            Distribution::Hash { keys, .. } | Distribution::BucketShuffle { keys, .. } => {
                keys.len() == promised.len()
                    && promised
                        .iter()
                        .zip(keys.iter())
                        .all(|(id, key)| columns.get(id) == Some(key))
            }
            _ => false,
        };
        if !matches {
            return Err(ContractLoweringError::InvalidJoin {
                node: "HashJoin",
                detail: "bound join output does not deliver the selected hash key positions",
            });
        }
    }
    Ok(result)
}

fn hash_join_output_distribution(
    kind: ContractJoinKind,
    build_side: ContractJoinSide,
    left: &LoweredNode,
    right: &LoweredNode,
) -> Distribution {
    match (kind, build_side) {
        (ContractJoinKind::Inner, ContractJoinSide::Left) => right.properties.distribution.clone(),
        (
            ContractJoinKind::Inner
            | ContractJoinKind::LeftOuter
            | ContractJoinKind::LeftSemi
            | ContractJoinKind::LeftAnti
            | ContractJoinKind::NullAwareLeftAnti
            | ContractJoinKind::LeftMark,
            _,
        ) => left.properties.distribution.clone(),
        (
            ContractJoinKind::RightOuter
            | ContractJoinKind::RightSemi
            | ContractJoinKind::RightAnti,
            _,
        ) => right.properties.distribution.clone(),
        (ContractJoinKind::FullOuter | ContractJoinKind::Cross, _) => Distribution::Unconstrained,
    }
}

fn set_op_declared_types_need_cast(columns: &[OutputColumn], published: &[OutputColumn]) -> bool {
    columns.iter().zip(published).any(|(column, published)| {
        let source = value_type(column);
        source != set_op_comparison_type(published, &source)
    })
}

fn set_op_comparison_type(published: &OutputColumn, source: &ValueType) -> ValueType {
    value_type(published)
        .with_nullable(source.nullable())
        .expect("validated root NULL contract")
}

fn occurrence_representatives(values: &[ValueId]) -> Vec<usize> {
    let mut first = BTreeMap::new();
    values
        .iter()
        .enumerate()
        .map(|(ordinal, value)| *first.entry(*value).or_insert(ordinal))
        .collect()
}

fn insert_output_column(
    node: &'static str,
    ordinal: usize,
    column: &OutputColumn,
    value: ValueId,
    columns: &mut BTreeMap<ColumnId, ValueId>,
) -> Result<(), ContractLoweringError> {
    if let Some(previous) = columns.insert(column.column_id, value)
        && previous != value
    {
        return Err(ContractLoweringError::OutputColumnMismatch {
            node,
            ordinal,
            detail: "one SQL column identity maps to different output values".into(),
        });
    }
    Ok(())
}

fn require_lowered_output_shape(
    node: &'static str,
    lowered: &LoweredNode,
    columns: &[OutputColumn],
) -> Result<(), ContractLoweringError> {
    if lowered.output.len() != columns.len() {
        return Err(ContractLoweringError::ArityMismatch {
            context: "lowered node output",
            expected: columns.len(),
            actual: lowered.output.len(),
        });
    }
    for (ordinal, (value, column)) in lowered.output.iter().zip(columns).enumerate() {
        if lowered.columns.get(&column.column_id) != Some(value) {
            return Err(ContractLoweringError::OutputColumnMismatch {
                node,
                ordinal,
                detail: "output occurrence differs from its SQL column identity".to_string(),
            });
        }
    }
    Ok(())
}

/// Bind the projected partition keys in signature order.
fn lower_window_partition_expressions(
    visitor: &mut ContractLoweringVisitor,
    owner: NodeId,
    expressions: &[TypedExpr],
    visible: &BTreeMap<ColumnId, ValueId>,
) -> Result<Box<[SortExpr]>, ContractLoweringError> {
    expressions
        .iter()
        .map(|expression| {
            let definition = visitor.lower_expression(owner, expression, visible)?;
            Ok(SortExpr {
                expr: visitor.root_definition(
                    owner,
                    definition,
                    EvaluationDemand::Value,
                    RootScope::Port(0),
                )?,
                direction: SortDirection::Ascending,
                null_ordering: NullOrdering::First,
            })
        })
        .collect::<Result<Vec<_>, _>>()
        .map(Vec::into_boxed_slice)
}

fn window_result_type(
    binding: &novarocks_functions::ResolvedFunctionBinding,
) -> Result<ValueType, ContractLoweringError> {
    let novarocks_functions::FunctionResultType::Scalar(result) = &binding.selected.result_type
    else {
        return Err(ContractLoweringError::InvalidWindow {
            detail: "window binding carries a relation result".to_string(),
        });
    };
    // The plan reads every type in its own vocabulary, where a list's element
    // is named `item`; a binding resolved against a connector's column carries
    // that connector's naming, and the two would differ over decoration the
    // window does not compute with.
    Ok(full_source_type(result))
}

fn bound_function_from_resolved(
    binding: &novarocks_functions::ResolvedFunctionBinding,
    result_type: &ValueType,
) -> BoundFunction {
    bound_function_from_selection(binding, &binding.selected, result_type)
}

fn bound_function_from_selection(
    binding: &novarocks_functions::ResolvedFunctionBinding,
    selected: &novarocks_functions::FunctionBindingSelection,
    result_type: &ValueType,
) -> BoundFunction {
    BoundFunction {
        legacy_metadata: Some(novarocks_expression_types::LegacyBindingMetadata {
            semantic_parameters: Box::default(),
            volatility: binding.semantics.volatility,
            argument_evaluation: binding.semantics.argument_evaluation,
            failure_behavior: binding.semantics.failure_behavior,
            intrinsic_row_error: binding.semantics.intrinsic_row_error,
        }),
        function_id: binding.function_id.clone(),
        overload: selected.overload.clone(),
        kind: binding.kind,
        argument_types: selected.argument_types.clone(),
        result_type: full_source_type(result_type),
    }
}

fn expression_is_replica_deterministic(expression: &TypedExpr) -> bool {
    !crate::analysis::any_expression(expression, &|expression| match &expression.kind {
        ExprKind::FunctionCall { binding, .. } => {
            binding.semantics.volatility != novarocks_physical_plan::FunctionVolatility::Immutable
        }
        ExprKind::AggregateCall { .. }
        | ExprKind::WindowCall { .. }
        | ExprKind::SubqueryPlaceholder { .. } => true,
        _ => false,
    })
}

fn lower_aggregate_binding(
    call: &crate::planner::payload::AggregateCall,
    phase: AggregatePhase,
    work: &mut CompileCheckpoints<'_>,
) -> Result<AggregateBinding, ContractLoweringError> {
    lower_aggregate_binding_from_selection(call, &call.source.binding().selected, phase, work)
}

fn lower_aggregate_binding_from_selection(
    call: &crate::planner::payload::AggregateCall,
    selected: &novarocks_functions::FunctionBindingSelection,
    phase: AggregatePhase,
    work: &mut CompileCheckpoints<'_>,
) -> Result<AggregateBinding, ContractLoweringError> {
    lower_captured_aggregate_binding(
        call.source.binding(),
        call.source.arguments().len(),
        call.source.order_by().len(),
        selected,
        phase,
        work,
    )
}

fn lower_captured_aggregate_binding(
    resolved: &SqlFunctionBinding,
    logical_count: usize,
    order_count: usize,
    selected: &novarocks_functions::FunctionBindingSelection,
    phase: AggregatePhase,
    work: &mut CompileCheckpoints<'_>,
) -> Result<AggregateBinding, ContractLoweringError> {
    if resolved.kind != novarocks_physical_plan::FunctionKind::Aggregate {
        return Err(ContractLoweringError::InvalidAggregate {
            detail: "call carries a non-aggregate function binding",
        });
    }
    if resolved.logical_argument_count != logical_count
        || selected.argument_types.len() != logical_count + order_count
    {
        return Err(ContractLoweringError::InvalidAggregate {
            detail: "binding logical/ORDER BY arity differs from the call",
        });
    }
    let novarocks_functions::FunctionResultType::Scalar(result_type) = &selected.result_type else {
        return Err(ContractLoweringError::InvalidAggregate {
            detail: "aggregate binding has a relation result",
        });
    };
    if selected.aggregate.is_some() != (order_count == 0)
        || (order_count != 0 && phase != AggregatePhase::Single)
    {
        return Err(ContractLoweringError::InvalidAggregate {
            detail: "ordered call and aggregate state capability differ",
        });
    }
    let merge_state = selected
        .aggregate
        .as_ref()
        .map(|state| {
            Ok::<_, ContractLoweringError>(novarocks_physical_plan::AggregateMergeBinding {
                state_interpretation: resolved
                    .aggregate_state_source()
                    .map(|facts| facts.clone_observed(work))
                    .transpose()?,
                state_argument_contract: state.state_argument_contract,
                intermediate_type: full_source_type(&state.intermediate_type),
                state_format: state.state_format.clone(),
            })
        })
        .transpose()?;
    // A call's own `result_type` is the type its phase's carrier column has,
    // not the aggregate's SQL result -- a partial `avg` carries its state
    // there. The phase carrier is checked against this binding where the
    // output layout is, so there is nothing to compare here.
    Ok(AggregateBinding {
        function: bound_function_from_selection(resolved.resolved(), selected, result_type),
        phase,
        logical_argument_count: u32::try_from(resolved.logical_argument_count).map_err(|_| {
            ContractLoweringError::InvalidAggregate {
                detail: "logical argument count exceeds u32",
            }
        })?,
        merge_state,
    })
}

/// Whether this aggregate's groups are complete when it is done with them.
///
/// A phase says so, and a `SELECT DISTINCT`-shaped aggregate has no call to
/// read a phase from -- so an aggregate that carries none answers from the
/// mode it was planned in, where a partial phase completes nothing.
/// Whether an aggregate in this mode emits each group finished.
///
/// This is the node's own fact, not its calls': a dedup phase reads a shuffle
/// on its keys and so finishes every group it emits, while still handing the
/// values on as state for the rollup above it to read.
const fn mode_completes_groups(mode: AggMode) -> bool {
    matches!(
        mode,
        AggMode::Single | AggMode::Global | AggMode::DistinctGlobal
    )
}

fn distribution_colocates(distribution: &Distribution, keys: &[ValueId]) -> bool {
    match distribution {
        Distribution::Singleton => true,
        Distribution::Hash { scheme, .. }
            if scheme.definition.algorithm == PartitionHashAlgorithm::VariantGroupingV1 =>
        {
            false
        }
        Distribution::Hash {
            keys: distribution_keys,
            ..
        }
        | Distribution::BucketShuffle {
            keys: distribution_keys,
            ..
        } => distribution_keys.iter().all(|key| keys.contains(key)),
        Distribution::Unconstrained
        | Distribution::RoundRobin
        | Distribution::Broadcast
        | Distribution::ConditionalKey { .. } => false,
    }
}

fn aggregate_output_distribution(input: &PhysicalProperties, output: &[ValueId]) -> Distribution {
    match &input.distribution {
        Distribution::Singleton => Distribution::Singleton,
        Distribution::Hash { scheme, .. }
            if scheme.definition.algorithm == PartitionHashAlgorithm::VariantGroupingV1 =>
        {
            Distribution::Unconstrained
        }
        Distribution::Hash { keys, .. } | Distribution::BucketShuffle { keys, .. }
            if keys.iter().all(|key| output.contains(key)) =>
        {
            input.distribution.clone()
        }
        Distribution::Unconstrained
        | Distribution::RoundRobin
        | Distribution::Broadcast
        | Distribution::Hash { .. }
        | Distribution::ConditionalKey { .. }
        | Distribution::BucketShuffle { .. } => Distribution::Unconstrained,
    }
}

/// Delegates to the contract so the rule has one definition while the
/// remaining node families move onto typed constructors.
fn passthrough_requirement(input: &PhysicalProperties) -> PhysicalProperties {
    novarocks_physical_plan::passthrough_requirement(input)
}

fn singleton_requirement() -> PhysicalProperties {
    PhysicalProperties {
        local: novarocks_physical_plan::LocalLayout::Unknown,
        distribution: Distribution::Singleton,
        row_multiplicity: RowMultiplicity::SingleCopy,
        ordering: Box::default(),
    }
}

fn require_singleton_input(
    node: &'static str,
    properties: &PhysicalProperties,
) -> Result<(), ContractLoweringError> {
    require_single_copy_input(node, properties)?;
    if properties.distribution == Distribution::Singleton {
        Ok(())
    } else {
        Err(ContractLoweringError::PropertyRequirementUnsatisfied {
            node,
            detail: "requires singleton distribution",
        })
    }
}

fn require_single_copy_input(
    node: &'static str,
    properties: &PhysicalProperties,
) -> Result<(), ContractLoweringError> {
    if properties.row_multiplicity == RowMultiplicity::SingleCopy {
        Ok(())
    } else {
        Err(ContractLoweringError::PropertyRequirementUnsatisfied {
            node,
            detail: "requires single-copy row ownership",
        })
    }
}

fn non_negative_row_count(context: &'static str, value: i64) -> Result<u64, ContractLoweringError> {
    u64::try_from(value).map_err(|_| ContractLoweringError::InvalidRowCount {
        context,
        value,
        detail: "value is negative",
    })
}

fn identity_column_ref(mut expression: &TypedExpr) -> Option<ColumnId> {
    loop {
        match &expression.kind {
            ExprKind::ColumnRef { column_id, .. } => return Some(*column_id),
            ExprKind::Nested(inner) if expression_type(inner) == expression_type(expression) => {
                expression = inner;
            }
            _ => return None,
        }
    }
}

fn lower_row_count_assertion(
    assertion: crate::planner::payload::PlanRowCountAssertion,
) -> RowCountAssertion {
    match assertion {
        crate::planner::payload::PlanRowCountAssertion::Eq => RowCountAssertion::Eq,
        crate::planner::payload::PlanRowCountAssertion::Ne => RowCountAssertion::Ne,
        crate::planner::payload::PlanRowCountAssertion::Lt => RowCountAssertion::Lt,
        crate::planner::payload::PlanRowCountAssertion::ScalarSubquery => {
            RowCountAssertion::ScalarSubquery
        }
        crate::planner::payload::PlanRowCountAssertion::Le => RowCountAssertion::Le,
        crate::planner::payload::PlanRowCountAssertion::Gt => RowCountAssertion::Gt,
        crate::planner::payload::PlanRowCountAssertion::Ge => RowCountAssertion::Ge,
    }
}

/// Keep the exact type authored by the column owner, including nested
/// Field names, metadata and dictionary facts. Call bindings consume that
/// same source type; lowering has no authority to normalize its decoration.
fn column_value_type(
    column: &novarocks_catalog_types::schema::ColumnDef,
    control: &dyn PureCompileControl,
) -> Result<ValueType, ContractLoweringError> {
    let mut work = CompileCheckpoints::try_new(control, CompilePhase::Validate)?;
    let declared = column.declared_value_type_observed::<ContractLoweringError>(|| {
        work.step().map_err(ContractLoweringError::from)
    })?;
    work.finish()?;
    Ok(full_source_type(&declared))
}

fn value_type(column: &OutputColumn) -> ValueType {
    full_source_type(&column.value_type)
}

/// Retain the authored type shared by values and their frozen calls.
fn full_source_type(ty: &ValueType) -> ValueType {
    ty.clone()
}

fn full_source_argument(argument: &FunctionArgumentType) -> FunctionArgumentType {
    argument.clone()
}

/// The type a plan states for one expression. See [`value_type`].
fn expression_type(expression: &TypedExpr) -> ValueType {
    full_source_type(&expression.value_type)
}

fn expect_children(plan: &PhysicalPlanNode, expected: usize) -> Result<(), ContractLoweringError> {
    if plan.children.len() == expected {
        Ok(())
    } else {
        Err(ContractLoweringError::ArityMismatch {
            context: physical_kind_name(&plan.kind),
            expected,
            actual: plan.children.len(),
        })
    }
}

/// Every column one node publishes stands in its own operator's layout.
///
/// Unlike an output shape, this does not fix an ordinal: a layout may carry
/// what the operator produces and never publishes.
fn require_outputs_within_layout(
    node: &'static str,
    outputs: &[OutputColumn],
    layout: &crate::planner::physical::AggregateOutputLayout,
) -> Result<(), ContractLoweringError> {
    let produced = layout
        .group_key_columns
        .iter()
        .chain(&layout.aggregate_columns)
        .map(|column| (column.column_id, column))
        .collect::<BTreeMap<_, _>>();
    for (ordinal, output) in outputs.iter().enumerate() {
        let Some(produced) = produced.get(&output.column_id) else {
            return Err(ContractLoweringError::OutputColumnMismatch {
                node,
                ordinal,
                detail: format!("{} is not produced by this operator", output.column_id),
            });
        };
        if produced.value_type.data_type() != output.value_type.data_type()
            || produced.value_type.nullable() != output.value_type.nullable()
        {
            return Err(ContractLoweringError::OutputColumnMismatch {
                node,
                ordinal,
                detail: format!(
                    "produced {:?} nullable={}, published {:?} nullable={}",
                    produced.value_type.data_type(),
                    produced.value_type.nullable(),
                    output.value_type.data_type(),
                    output.value_type.nullable()
                ),
            });
        }
    }
    Ok(())
}

/// Checks a node that passes its child's rows through unchanged.
///
/// Every operator publishes the columns it declares, with one exception: an
/// aggregate emits its whole layout and narrows only where a projection above
/// it reads less, so a node standing between the two is written against the
/// layout rather than against the shorter list the aggregate publishes.
fn require_passthrough_shape(
    node: &'static str,
    outputs: &[OutputColumn],
    child: &PhysicalPlanNode,
) -> Result<(), ContractLoweringError> {
    let PhysicalPlanKind::HashAggregate(aggregate) = &child.kind else {
        return require_output_shape(node, outputs, &child.output_columns);
    };
    let produced = aggregate
        .output_layout
        .group_key_columns
        .iter()
        .chain(&aggregate.output_layout.aggregate_columns)
        .cloned()
        .collect::<Vec<_>>();
    require_output_shape(node, outputs, &produced)
}

/// The runtime filters this plan cannot state.
///
/// A filter prunes rows by a value that stands in the data flow, so a probe
/// written as an expression -- a join key one side had to convert -- has
/// nothing for the plan to name.
///
/// One filter also carries one type. Its artifact is built from the values
/// its producer sees and read against the values its consumers see, and the
/// contract binding those two ends names a single type, so a join whose two
/// keys are declared at different widths has no one type to state the filter
/// in. Sending the wider type would have the consumer read a column it does
/// not have.
///
/// A filter is an optimization: a plan that cannot state one states the query
/// without it, which is the same answer read from more rows. The decision is
/// made once, over the whole plan, because a filter's producer and its
/// consumers are lowered apart and have to agree.
fn unstatable_runtime_filters(
    plan: &PhysicalPlanNode,
    work: &mut CompileCheckpoints<'_>,
) -> Result<BTreeSet<i32>, ContractLoweringError> {
    let mut unstatable = BTreeSet::new();
    let mut built_types = BTreeMap::new();
    let mut probes: Vec<(i32, ValueType)> = Vec::new();
    let mut pending = vec![plan];
    while let Some(node) = pending.pop() {
        work.step()?;
        for intent in &node.probe_runtime_filters {
            work.step()?;
            match identity_column_ref(&intent.probe_expr) {
                Some(_) => probes.push((intent.filter_id, intent.probe_expr.value_type.clone())),
                None => {
                    unstatable.insert(intent.filter_id);
                }
            }
        }
        // A join's filter is built and probed on the two halves of one
        // equality, and each half has to be a value of the filter's one type
        // for the plan to name it.
        if let PhysicalPlanKind::HashJoin(join) = &node.kind {
            for intent in &join.build_runtime_filters {
                work.step()?;
                let condition = join
                    .condition
                    .keys()
                    .get(intent.expr_order)
                    .ok_or_else(|| ContractLoweringError::InvalidRuntimeFilter {
                        id: intent.filter_id,
                        detail: format!("selected equality key {} is absent", intent.expr_order),
                    })?;
                let stated = if condition.facts.runtime_filter_eligible
                    && identity_column_ref(&condition.left).is_some()
                    && identity_column_ref(&condition.right).is_some()
                {
                    let left = &condition.left.value_type;
                    let right = &condition.right.value_type;
                    if left
                        .exactly_equals_shared_observed::<ContractLoweringError>(right, || {
                            work.step().map_err(ContractLoweringError::from)
                        })?
                    {
                        Some(left.clone())
                    } else {
                        None
                    }
                } else {
                    None
                };
                match stated {
                    Some(ty) => {
                        built_types.insert(intent.filter_id, ty);
                    }
                    None => {
                        unstatable.insert(intent.filter_id);
                    }
                }
            }
        }
        if let PhysicalPlanKind::HashAggregate(aggregate) = &node.kind {
            for intent in &aggregate.topn_runtime_filter_builds {
                work.step()?;
                built_types.insert(intent.filter_id, intent.group_key_expr.value_type.clone());
            }
        }
        for child in &node.children {
            work.step()?;
            pending.push(child);
        }
    }
    for (filter_id, probe_type) in probes {
        work.step()?;
        if let Some(built) = built_types.get(&filter_id)
            && !built
                .exactly_equals_shared_observed::<ContractLoweringError>(&probe_type, || {
                    work.step().map_err(ContractLoweringError::from)
                })?
        {
            return Err(ContractLoweringError::InvalidRuntimeFilter {
                id: filter_id,
                detail: "selected probe type differs from the producer domain".into(),
            });
        }
    }
    Ok(unstatable)
}

/// All content roles must agree exactly after legal root-nullability widening.
fn content_apply_value_type(
    planned: &ValueType,
    weighted: &ValueType,
    target: &ValueType,
    work: &mut CompileCheckpoints<'_>,
) -> Result<Option<ValueType>, ContractLoweringError> {
    for input in [weighted, target] {
        if !planned.same_physical_binding_ignoring_root_nullability_observed(input, || {
            work.step().map_err(ContractLoweringError::from)
        })? {
            return Ok(None);
        }
    }
    Ok(Some(planned.with_nullable(
        planned.nullable() || weighted.nullable() || target.nullable(),
    )?))
}

/// The type a value takes when it publishes an expression's answer.
///
/// The declaration says what the statement published; the expression says
/// what it can answer. Where the expression may answer null the declaration
/// did not expect -- because something below it nulls a column the analyzer
/// had read as never null -- the value admits it too. A value that admitted
/// less would state something its own definition disproves.
fn published_value_type(declared: &ValueType, expression: &ValueType) -> ValueType {
    declared
        .with_nullable(declared.nullable() || expression.nullable())
        .expect("validated published root NULL contract")
}

/// Whether an expression of this kind answers null wherever an operand does.
///
/// These are the kinds that answer about their operands' values. `IS NULL`,
/// `IS TRUE` and null-safe equality answer about the absence itself and are
/// total; a function decides for itself, which is why `coalesce` over a null
/// argument is not null; and a literal or a value says what it says.
const fn kind_follows_operand_nullability(kind: &ContractExprKind) -> bool {
    matches!(
        kind,
        ContractExprKind::Cast { .. }
            | ContractExprKind::Case { .. }
            | ContractExprKind::Conjunction { .. }
            | ContractExprKind::Disjunction { .. }
    )
}

/// The expressions one of those kinds answers about.
fn collect_operand_expressions(kind: &ContractExprKind, operands: &mut Vec<ExprId>) {
    match kind {
        ContractExprKind::Cast { expr, .. } => {
            operands.push(*expr);
        }

        ContractExprKind::Conjunction { args } | ContractExprKind::Disjunction { args } => {
            operands.extend(args.iter().copied());
        }
        ContractExprKind::Case {
            operand,
            when_then,
            else_expr,
            ..
        } => {
            operands.extend(operand.iter().copied());
            operands.extend(when_then.iter().map(|(_, then)| *then));
            operands.extend(else_expr.iter().copied());
        }
        _ => {}
    }
}

/// Whether a node's payload names a subsequence of the columns it carries.
///
/// A node that passes its rows through carries whatever its input carried.
/// What the payload lists is what the statement reads above it, in the order
/// it reads them, which is why the two can differ in width but never in order
/// or identity.
fn require_published_subsequence(
    node: &'static str,
    carried: &[OutputColumn],
    published: &[OutputColumn],
) -> Result<(), ContractLoweringError> {
    let mut carried = carried.iter();
    for (ordinal, column) in published.iter().enumerate() {
        let found = carried.any(|candidate| {
            candidate.column_id == column.column_id
                && candidate.value_type.data_type() == column.value_type.data_type()
                && candidate.value_type.nullable() == column.value_type.nullable()
        });
        if !found {
            return Err(ContractLoweringError::OutputColumnMismatch {
                node,
                ordinal,
                detail: format!(
                    "published column {} {:?} nullable={} is not carried in that order",
                    column.column_id,
                    column.value_type.data_type(),
                    column.value_type.nullable()
                ),
            });
        }
    }
    Ok(())
}

fn require_output_shape(
    node: &'static str,
    actual: &[OutputColumn],
    expected: &[OutputColumn],
) -> Result<(), ContractLoweringError> {
    if actual.len() != expected.len() {
        return Err(ContractLoweringError::ArityMismatch {
            context: node,
            expected: expected.len(),
            actual: actual.len(),
        });
    }
    for (ordinal, (actual, expected)) in actual.iter().zip(expected).enumerate() {
        if actual.column_id != expected.column_id
            || actual.value_type.data_type() != expected.value_type.data_type()
            || actual.value_type.nullable() != expected.value_type.nullable()
        {
            return Err(ContractLoweringError::OutputColumnMismatch {
                node,
                ordinal,
                detail: format!(
                    "expected {} {:?} nullable={}, got {} {:?} nullable={}",
                    expected.column_id,
                    expected.value_type.data_type(),
                    expected.value_type.nullable(),
                    actual.column_id,
                    actual.value_type.data_type(),
                    actual.value_type.nullable()
                ),
            });
        }
    }
    Ok(())
}

fn checked_ordinal(context: &'static str, ordinal: usize) -> Result<u32, ContractLoweringError> {
    u32::try_from(ordinal).map_err(|_| ContractLoweringError::OrdinalOverflow { context, ordinal })
}

fn require_decimal_precision(
    unscaled: i128,
    precision: u8,
    kind: &'static str,
) -> Result<(), ContractLoweringError> {
    let digits = if unscaled == 0 {
        1
    } else {
        unscaled.unsigned_abs().ilog10() + 1
    };
    if digits <= u32::from(precision) {
        Ok(())
    } else {
        Err(ContractLoweringError::InvalidLiteral {
            kind,
            detail: format!(
                "unscaled value requires {digits} digits, exceeding precision {precision}"
            ),
        })
    }
}

fn require_decimal256_precision(
    unscaled: arrow::datatypes::i256,
    precision: u8,
) -> Result<(), ContractLoweringError> {
    // A 256-bit value has no cheap base-ten logarithm, and its digits are what
    // its decimal spelling says they are.
    let digits = unscaled
        .to_string()
        .trim_start_matches('-')
        .trim_start_matches('0')
        .len()
        .max(1);
    if digits <= usize::from(precision) {
        Ok(())
    } else {
        Err(ContractLoweringError::InvalidLiteral {
            kind: "Decimal",
            detail: format!(
                "unscaled value requires {digits} digits, exceeding precision {precision}"
            ),
        })
    }
}

/// Reads one decimal literal as the unscaled 256-bit value it stands for.
///
/// Same reading as the 128-bit case beside it, in the only integer wide enough
/// to hold it: the digits are shifted to the declared scale, and a shift that
/// would drop a digit is refused rather than rounded.
fn parse_decimal256(
    value: &str,
    scale: i8,
) -> Result<arrow::datatypes::i256, ContractLoweringError> {
    use arrow::datatypes::i256;

    let invalid = |detail: String| ContractLoweringError::InvalidLiteral {
        kind: "Decimal",
        detail,
    };
    let (negative, unsigned) = match value.strip_prefix('-') {
        Some(unsigned) => (true, unsigned),
        None => (false, value.strip_prefix('+').unwrap_or(value)),
    };
    let mut parts = unsigned.split('.');
    let integer = parts.next().unwrap_or_default();
    let fraction = parts.next().unwrap_or_default();
    if parts.next().is_some()
        || (integer.is_empty() && fraction.is_empty())
        || !integer.bytes().all(|byte| byte.is_ascii_digit())
        || !fraction.bytes().all(|byte| byte.is_ascii_digit())
    {
        return Err(invalid(format!("{value:?} is not a plain decimal literal")));
    }
    let digits = format!("{integer}{fraction}");
    let signed = if negative {
        format!("-{digits}")
    } else {
        digits
    };
    let mut unscaled = i256::from_string(&signed)
        .ok_or_else(|| invalid(format!("{value:?} exceeds Decimal256")))?;
    let fraction_digits = i32::try_from(fraction.len())
        .map_err(|_| invalid(format!("{value:?} has too many fractional digits")))?;
    let adjustment = i32::from(scale) - fraction_digits;
    let ten = i256::from_i128(10);
    let power = |exponent: u32| -> Result<i256, ContractLoweringError> {
        let mut power = i256::ONE;
        for _ in 0..exponent {
            power = power.checked_mul(ten).ok_or_else(|| {
                invalid(format!("{value:?} cannot be represented at scale {scale}"))
            })?;
        }
        Ok(power)
    };
    if adjustment >= 0 {
        unscaled = unscaled
            .checked_mul(power(adjustment.unsigned_abs())?)
            .ok_or_else(|| invalid(format!("{value:?} exceeds Decimal256 at scale {scale}")))?;
    } else {
        let power = power(adjustment.unsigned_abs())?;
        if unscaled.checked_rem(power) != Some(i256::ZERO) {
            return Err(invalid(format!(
                "{value:?} loses precision at scale {scale}"
            )));
        }
        unscaled = unscaled
            .checked_div(power)
            .ok_or_else(|| invalid(format!("{value:?} cannot be represented at scale {scale}")))?;
    }
    Ok(unscaled)
}

fn parse_decimal128(value: &str, scale: i8) -> Result<i128, ContractLoweringError> {
    let (negative, unsigned) = match value.strip_prefix('-') {
        Some(unsigned) => (true, unsigned),
        None => (false, value.strip_prefix('+').unwrap_or(value)),
    };
    let mut parts = unsigned.split('.');
    let integer = parts.next().unwrap_or_default();
    let fraction = parts.next().unwrap_or_default();
    if parts.next().is_some()
        || (integer.is_empty() && fraction.is_empty())
        || !integer.bytes().all(|byte| byte.is_ascii_digit())
        || !fraction.bytes().all(|byte| byte.is_ascii_digit())
    {
        return Err(ContractLoweringError::InvalidLiteral {
            kind: "Decimal",
            detail: format!("{value:?} is not a plain decimal literal"),
        });
    }

    let digits = format!("{integer}{fraction}");
    let signed = if negative {
        format!("-{digits}")
    } else {
        digits
    };
    let mut unscaled =
        signed
            .parse::<i128>()
            .map_err(|error| ContractLoweringError::InvalidLiteral {
                kind: "Decimal",
                detail: format!("{value:?} exceeds Decimal128: {error}"),
            })?;
    let fraction_digits =
        i32::try_from(fraction.len()).map_err(|_| ContractLoweringError::InvalidLiteral {
            kind: "Decimal",
            detail: format!("{value:?} has too many fractional digits"),
        })?;
    let adjustment = i32::from(scale) - fraction_digits;
    if adjustment >= 0 {
        let power = 10_i128.checked_pow(adjustment as u32).ok_or_else(|| {
            ContractLoweringError::InvalidLiteral {
                kind: "Decimal",
                detail: format!("{value:?} cannot be represented at scale {scale}"),
            }
        })?;
        unscaled =
            unscaled
                .checked_mul(power)
                .ok_or_else(|| ContractLoweringError::InvalidLiteral {
                    kind: "Decimal",
                    detail: format!("{value:?} exceeds Decimal128 at scale {scale}"),
                })?;
    } else {
        let power = 10_i128
            .checked_pow(adjustment.unsigned_abs())
            .ok_or_else(|| ContractLoweringError::InvalidLiteral {
                kind: "Decimal",
                detail: format!("{value:?} cannot be represented at scale {scale}"),
            })?;
        if unscaled % power != 0 {
            return Err(ContractLoweringError::InvalidLiteral {
                kind: "Decimal",
                detail: format!("{value:?} loses precision at scale {scale}"),
            });
        }
        unscaled /= power;
    }
    Ok(unscaled)
}

fn check_maintenance_input(kind: &PhysicalPlanKind) -> Result<(), ContractLoweringError> {
    use PhysicalPlanKind::*;
    match kind {
        // These sources and transforms run until upstream EOS. Values may
        // represent a compiler-proved empty input after simplification.
        Scan(_)
        | Values(_)
        | Filter(_)
        | Project(_)
        | Sort(_)
        | TopN(_)
        | Window(_)
        | Repeat(_)
        | HashAggregate(_)
        | SetOp(_)
        | Redistribute(_)
        | ChangeEventExpand(_)
        | ContentApply { .. }
        | PersistentGroupingHash(_) => Ok(()),
        // Both probes consume the frozen local drain policy for empty builds.
        HashJoin(_) | NestLoopJoin(_) => Ok(()),
        _ => Err(ContractLoweringError::UnsupportedMaintenanceInput(
            physical_kind_name(kind),
        )),
    }
}

fn summary_value_type(field: novarocks_physical_plan::SummaryField) -> ValueType {
    use novarocks_physical_plan::SummaryWireType;
    ValueType::new(
        match field.wire_type() {
            SummaryWireType::Int64 => DataType::Int64,
            SummaryWireType::FixedSizeBinary(width) => DataType::FixedSizeBinary(i32::from(width)),
        },
        false,
    )
}

fn physical_kind_name(kind: &PhysicalPlanKind) -> &'static str {
    match kind {
        PhysicalPlanKind::Scan(_) => "Scan",
        PhysicalPlanKind::Filter(_) => "Filter",
        PhysicalPlanKind::Project(_) => "Project",

        PhysicalPlanKind::Sort(_) => "Sort",
        PhysicalPlanKind::Limit(_) => "Limit",
        PhysicalPlanKind::Values(_) => "Values",
        PhysicalPlanKind::SystemTable(_) => "SystemTable",
        PhysicalPlanKind::Repeat(_) => "Repeat",
        PhysicalPlanKind::Window(_) => "Window",
        PhysicalPlanKind::RowPattern(_) => "RowPattern",
        PhysicalPlanKind::GenerateSeries(_) => "GenerateSeries",
        PhysicalPlanKind::TableFunction(_) => "TableFunction",
        PhysicalPlanKind::AssertOneRow(_) => "AssertOneRow",
        PhysicalPlanKind::TopN(_) => "TopN",
        PhysicalPlanKind::HashAggregate(_) => "HashAggregate",
        PhysicalPlanKind::HashJoin(_) => "HashJoin",
        PhysicalPlanKind::NestLoopJoin(_) => "NestLoopJoin",
        PhysicalPlanKind::SetOp(_) => "SetOp",
        PhysicalPlanKind::ChangeEventExpand(_) => "ChangeEventExpand",
        PhysicalPlanKind::ContentApply { .. } => "ContentApply",
        PhysicalPlanKind::PersistentGroupingHash(_) => "PersistentGroupingHash",
        PhysicalPlanKind::CTEAnchor(_) => "CTEAnchor",
        PhysicalPlanKind::CTEProduce(_) => "CTEProduce",
        PhysicalPlanKind::CTEConsume(_) => "CTEConsume",
        PhysicalPlanKind::Redistribute(_) => "Redistribute",
    }
}

fn expression_kind_name(kind: &ExprKind) -> &'static str {
    match kind {
        ExprKind::ColumnRef { .. } => "ColumnRef",
        ExprKind::Let { .. } => "Let",
        ExprKind::StaticMark => "StaticMark",
        ExprKind::LocalValue(_) => "LocalValue",
        ExprKind::LambdaParamRef { .. } => "LambdaParamRef",
        ExprKind::Literal(_) | ExprKind::Constant(_) => "Literal",
        ExprKind::BooleanConnective { .. } => "BinaryOp",
        ExprKind::FunctionCall { .. } => "FunctionCall",
        ExprKind::LambdaFunction { .. } => "LambdaFunction",
        ExprKind::AggregateCall { .. } => "AggregateCall",
        ExprKind::Cast { .. } => "Cast",
        ExprKind::IsNull { .. } => "IsNull",
        ExprKind::Case { .. } => "Case",
        ExprKind::Nested(_) => "Nested",
        ExprKind::WindowCall { .. } => "WindowCall",
        ExprKind::SubqueryPlaceholder { .. } => "SubqueryPlaceholder",
        ExprKind::Lambda { .. } => "Lambda",
    }
}

#[derive(Debug)]
pub(crate) enum ContractLoweringError {
    Display(Box<crate::compiler::SqlCompileError>),
    ComparisonCoercion(novarocks_scalar_types::ComparisonCoercionFailure),
    ConstantSource(novarocks_constant_types::ConstantError),
    Unit(novarocks_expression_types::UnitError),
    FunctionBinding(novarocks_functions::FunctionBindingError),
    Semantics(super::package_semantics::PackageSemanticsError),
    CallRequests(novarocks_physical_plan::CallRequestError),
    Control(CompileControlError),
    AggregateSource(AggregateRequestCaptureError),
    LogicalCallSource(LogicalCallArgumentCaptureError),
    IdentitySpaceExhausted(&'static str),
    InvalidPlanIdentity {
        detail: String,
    },
    UnexpectedFragment {
        node: &'static str,
        expected: FragmentId,
        actual: FragmentId,
    },
    EmptyPartitionKeys {
        node: &'static str,
    },
    InvalidPartitionExpressions {
        node: &'static str,
        detail: &'static str,
    },
    MissingPlannerFact {
        node: &'static str,
        fact: &'static str,
    },
    InvalidJoin {
        node: &'static str,
        detail: &'static str,
    },
    InvalidJoinKeys {
        node: &'static str,
        detail: String,
    },
    JoinPredicateIsNotBoolean {
        node: &'static str,
        actual: DataType,
    },
    AmbiguousInputColumn {
        node: &'static str,
        column: ColumnId,
    },
    UnsupportedSetOp {
        detail: &'static str,
    },
    UnsupportedMaintenanceInput(&'static str),
    InvalidSetOp {
        detail: &'static str,
    },
    InvalidAggregate {
        detail: &'static str,
    },

    InvalidRepeat {
        detail: String,
    },
    InvalidWindow {
        detail: String,
    },
    InvalidTableFunction {
        detail: String,
    },
    InvalidCte {
        detail: String,
    },
    InvalidWrite {
        detail: String,
    },
    DuplicateFragmentCompletion {
        fragment: FragmentId,
    },
    IncompleteFragment {
        fragment: FragmentId,
    },
    UnknownFragmentCompletion {
        fragment: FragmentId,
    },
    UnsupportedNode {
        kind: &'static str,
    },
    UnsupportedExpression {
        kind: &'static str,
    },
    InvalidLambda {
        detail: String,
    },
    UnsupportedRuntimeFilters {
        node: &'static str,
        count: usize,
    },
    InvalidRuntimeFilter {
        id: i32,
        detail: String,
    },
    InvalidWaitGraph {
        detail: String,
    },
    UnsupportedWaitCycle(crate::compiler::StructuralWaitCycle),
    UnsupportedSortMode {
        detail: &'static str,
    },
    UnsupportedTopNShape {
        detail: &'static str,
    },
    ArityMismatch {
        context: &'static str,
        expected: usize,
        actual: usize,
    },
    OutputColumnMismatch {
        node: &'static str,
        ordinal: usize,
        detail: String,
    },
    DuplicateColumnDefinition {
        node: &'static str,
        column: ColumnId,
    },
    UnknownColumnReference(ColumnId),
    PredicateIsNotBoolean {
        actual: DataType,
    },
    ExpressionTypeMismatch {
        context: String,
        expected: ValueType,
        actual: ValueType,
    },
    InvalidLiteral {
        kind: &'static str,
        detail: String,
    },
    InvalidFunctionBinding {
        detail: String,
    },
    ConnectorRead {
        detail: String,
    },
    InvalidAssertion {
        detail: &'static str,
    },
    InvalidGenerateSeries {
        detail: &'static str,
    },
    InvalidRowCount {
        context: &'static str,
        value: i64,
        detail: &'static str,
    },
    RowCountOverflow {
        node: &'static str,
    },
    EmptyOrdering {
        node: &'static str,
    },
    OrderingExpressionIsNotValue {
        ordinal: usize,
    },
    PropertyRequirementUnsatisfied {
        node: &'static str,
        detail: &'static str,
    },
    OrdinalOverflow {
        context: &'static str,
        ordinal: usize,
    },
    Build(BuildError),
    Validation(ValidationErrors),
}

impl fmt::Display for ContractLoweringError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::FunctionBinding(cause) => cause.fmt(formatter),
            Self::Semantics(cause) => cause.fmt(formatter),
            Self::ComparisonCoercion(cause) => cause.fmt(formatter),
            Self::CallRequests(error) => error.fmt(formatter),
            Self::Display(error) => error.fmt(formatter),
            Self::Control(error) => error.fmt(formatter),
            Self::AggregateSource(error) => error.fmt(formatter),
            Self::LogicalCallSource(error) => error.fmt(formatter),
            Self::IdentitySpaceExhausted(kind) => {
                write!(formatter, "{kind} identity space exhausted")
            }
            Self::InvalidPlanIdentity { detail } => {
                write!(formatter, "invalid plan-local identity: {detail}")
            }
            Self::UnexpectedFragment {
                node,
                expected,
                actual,
            } => write!(
                formatter,
                "{node} expected fragment {}, got fragment {}",
                expected.get(),
                actual.get()
            ),
            Self::EmptyPartitionKeys { node } => {
                write!(formatter, "{node} has no partition keys")
            }
            Self::InvalidPartitionExpressions { node, detail } => {
                write!(formatter, "invalid {node} partition expressions: {detail}")
            }
            Self::MissingPlannerFact { node, fact } => {
                write!(formatter, "{node} lacks planner fact: {fact}")
            }
            Self::InvalidJoin { node, detail } => write!(formatter, "invalid {node}: {detail}"),
            Self::InvalidJoinKeys { node, detail } => {
                write!(formatter, "invalid {node}: {detail}")
            }
            Self::JoinPredicateIsNotBoolean { node, actual } => {
                write!(
                    formatter,
                    "{node} predicate has non-Boolean type {actual:?}"
                )
            }
            Self::AmbiguousInputColumn { node, column } => {
                write!(formatter, "{node} input column {column} is ambiguous")
            }
            Self::UnsupportedMaintenanceInput(node) => {
                write!(
                    formatter,
                    "MV maintenance cannot prove full input coverage for {node}"
                )
            }
            Self::UnsupportedSetOp { detail } => {
                write!(formatter, "unsupported final SetOp: {detail}")
            }
            Self::InvalidSetOp { detail } => write!(formatter, "invalid SetOp: {detail}"),
            Self::InvalidAggregate { detail } => {
                write!(formatter, "invalid HashAggregate: {detail}")
            }

            Self::InvalidRepeat { detail } => write!(formatter, "invalid Repeat: {detail}"),
            Self::InvalidWindow { detail } => write!(formatter, "invalid Window: {detail}"),
            Self::InvalidTableFunction { detail } => {
                write!(formatter, "invalid TableFunction: {detail}")
            }
            Self::InvalidCte { detail } => write!(formatter, "invalid CTE: {detail}"),
            Self::InvalidWrite { detail } => write!(formatter, "invalid final write: {detail}"),
            Self::DuplicateFragmentCompletion { fragment } => write!(
                formatter,
                "fragment {} has more than one root/sink completion",
                fragment.get()
            ),
            Self::IncompleteFragment { fragment } => write!(
                formatter,
                "fragment {} has no root/sink completion",
                fragment.get()
            ),
            Self::UnknownFragmentCompletion { fragment } => write!(
                formatter,
                "completion references unknown fragment {}",
                fragment.get()
            ),
            Self::UnsupportedNode { kind } => {
                write!(
                    formatter,
                    "final physical-plan lowering does not support {kind}"
                )
            }
            Self::InvalidLambda { detail } => write!(formatter, "invalid lambda: {detail}"),
            Self::UnsupportedExpression { kind } => write!(
                formatter,
                "final physical-plan lowering does not support expression {kind}"
            ),
            Self::UnsupportedRuntimeFilters { node, count } => write!(
                formatter,
                "final physical-plan lowering does not yet bind {count} runtime filter(s) on {node}"
            ),
            Self::InvalidRuntimeFilter { id, detail } => {
                write!(formatter, "runtime filter {id} is invalid: {detail}")
            }
            Self::InvalidWaitGraph { detail } => {
                write!(formatter, "invalid physical wait graph: {detail}")
            }
            Self::UnsupportedWaitCycle(cause) => cause.fmt(formatter),
            Self::UnsupportedSortMode { detail } => {
                write!(formatter, "unsupported final Sort mode: {detail}")
            }
            Self::UnsupportedTopNShape { detail } => {
                write!(formatter, "unsupported final TopN shape: {detail}")
            }
            Self::ArityMismatch {
                context,
                expected,
                actual,
            } => write!(
                formatter,
                "{context} expected {expected} item(s), got {actual}"
            ),
            Self::OutputColumnMismatch {
                node,
                ordinal,
                detail,
            } => write!(
                formatter,
                "{node} output column {ordinal} is inconsistent: {detail}"
            ),
            Self::DuplicateColumnDefinition { node, column } => {
                write!(formatter, "{node} defines column {column} more than once")
            }
            Self::UnknownColumnReference(column) => {
                write!(formatter, "expression references invisible column {column}")
            }
            Self::PredicateIsNotBoolean { actual } => {
                write!(
                    formatter,
                    "Filter predicate has non-Boolean type {actual:?}"
                )
            }
            Self::ExpressionTypeMismatch {
                context,
                expected,
                actual,
            } => write!(
                formatter,
                "{context} expected expression type {expected:?}, got {actual:?}"
            ),
            Self::ConstantSource(cause) => {
                write!(formatter, "constant admission limit: {cause}")
            }
            Self::Unit(cause) => cause.fmt(formatter),
            Self::InvalidLiteral { kind, detail } => {
                write!(formatter, "invalid {kind} literal: {detail}")
            }
            Self::InvalidFunctionBinding { detail } => {
                write!(formatter, "invalid exact function binding: {detail}")
            }
            Self::ConnectorRead { detail } => {
                write!(formatter, "invalid finalized connector read: {detail}")
            }
            Self::InvalidAssertion { detail } => {
                write!(formatter, "invalid row-count assertion: {detail}")
            }
            Self::InvalidGenerateSeries { detail } => {
                write!(formatter, "invalid GenerateSeries: {detail}")
            }
            Self::InvalidRowCount {
                context,
                value,
                detail,
            } => write!(formatter, "invalid {context} {value}: {detail}"),
            Self::RowCountOverflow { node } => {
                write!(formatter, "{node} limit plus offset exceeds u64")
            }
            Self::EmptyOrdering { node } => write!(formatter, "{node} has no ordering keys"),
            Self::OrderingExpressionIsNotValue { ordinal } => write!(
                formatter,
                "ordering expression {ordinal} is not a materialized value"
            ),
            Self::PropertyRequirementUnsatisfied { node, detail } => {
                write!(
                    formatter,
                    "{node} input property proof is incomplete: {detail}"
                )
            }
            Self::OrdinalOverflow { context, ordinal } => {
                write!(formatter, "{context} ordinal {ordinal} exceeds u32")
            }
            Self::Build(error) => write!(formatter, "final physical-plan build failed: {error}"),
            Self::Validation(error) => {
                write!(formatter, "final physical-plan validation failed: {error}")
            }
        }
    }
}

impl std::error::Error for ContractLoweringError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::FunctionBinding(cause) => Some(cause),
            Self::Semantics(cause) => Some(cause),
            Self::ComparisonCoercion(cause) => Some(cause),
            Self::ConstantSource(cause) => Some(cause),
            Self::Unit(cause) => Some(cause),
            Self::UnsupportedWaitCycle(cause) => Some(cause),
            _ => None,
        }
    }
}

impl From<novarocks_constant_types::ConstantError> for ContractLoweringError {
    fn from(error: novarocks_constant_types::ConstantError) -> Self {
        match error {
            novarocks_constant_types::ConstantError::Control(error) => Self::Control(error),
            error @ novarocks_constant_types::ConstantError::Limit(_) => {
                Self::ConstantSource(error)
            }
            error => Self::InvalidLiteral {
                kind: "checked constant",
                detail: error.to_string(),
            },
        }
    }
}

impl From<novarocks_physical_plan::ConstantReferenceError> for ContractLoweringError {
    fn from(error: novarocks_physical_plan::ConstantReferenceError) -> Self {
        match error {
            novarocks_physical_plan::ConstantReferenceError::Control(error) => Self::Control(error),
            novarocks_physical_plan::ConstantReferenceError::Constant(error) => Self::from(error),
            error => Self::InvalidLiteral {
                kind: "checked constant",
                detail: error.to_string(),
            },
        }
    }
}

impl From<novarocks_physical_plan::FrozenCallError> for ContractLoweringError {
    fn from(error: novarocks_physical_plan::FrozenCallError) -> Self {
        match error {
            novarocks_physical_plan::FrozenCallError::Control(cause) => Self::Control(cause),
            _ => Self::InvalidAggregate {
                detail: "aggregate source journal physical-call coverage is invalid",
            },
        }
    }
}

impl From<SqlOperationalProjectionError> for ContractLoweringError {
    fn from(error: SqlOperationalProjectionError) -> Self {
        match error {
            SqlOperationalProjectionError::Control(cause) => Self::Control(cause),
            SqlOperationalProjectionError::Constant(
                error @ novarocks_constant_types::ConstantError::Limit(_),
            )
            | SqlOperationalProjectionError::Reference(
                novarocks_physical_plan::ConstantReferenceError::Constant(
                    error @ novarocks_constant_types::ConstantError::Limit(_),
                ),
            ) => Self::ConstantSource(error),
            error => Self::InvalidFunctionBinding {
                detail: format!("scalar operational source: {error}"),
            },
        }
    }
}

impl From<LogicalCallArgumentCaptureError> for ContractLoweringError {
    fn from(error: LogicalCallArgumentCaptureError) -> Self {
        match error {
            LogicalCallArgumentCaptureError::Control(cause) => Self::Control(cause),
            LogicalCallArgumentCaptureError::Binding(
                novarocks_functions::FunctionBindingError::Constant(
                    source @ novarocks_constant_types::ConstantError::Limit(_),
                ),
            ) => Self::ConstantSource(source),
            other => Self::LogicalCallSource(other),
        }
    }
}
impl From<super::lowered_draft::SqlSourceJournalError> for ContractLoweringError {
    fn from(error: super::lowered_draft::SqlSourceJournalError) -> Self {
        match error {
            super::lowered_draft::SqlSourceJournalError::Control(cause) => Self::Control(cause),
            _ => Self::InvalidFunctionBinding {
                detail: "scalar source journal emission association is invalid".into(),
            },
        }
    }
}

impl From<AggregateRequestCaptureError> for ContractLoweringError {
    fn from(error: AggregateRequestCaptureError) -> Self {
        match error {
            AggregateRequestCaptureError::Control(cause) => Self::Control(cause),
            other => Self::AggregateSource(other),
        }
    }
}

impl From<CompileControlError> for ContractLoweringError {
    fn from(error: CompileControlError) -> Self {
        Self::Control(error)
    }
}

impl From<novarocks_scalar_types::ValueTypeError> for ContractLoweringError {
    fn from(error: novarocks_scalar_types::ValueTypeError) -> Self {
        match error {
            novarocks_scalar_types::ValueTypeError::TooDeep
            | novarocks_scalar_types::ValueTypeError::TooManyNodes => {
                Self::Control(CompileControlError::ResourceExhausted)
            }
            error => invalid_write(error.to_string()),
        }
    }
}
impl From<crate::column_value_type::ColumnValueTypeError> for ContractLoweringError {
    fn from(error: crate::column_value_type::ColumnValueTypeError) -> Self {
        match error {
            crate::column_value_type::ColumnValueTypeError::Type(error) => Self::from(error),
            error => invalid_write(error.to_string()),
        }
    }
}

impl From<ContractLoweringError> for crate::compiler::SqlCompileError {
    fn from(error: ContractLoweringError) -> Self {
        match error {
            ContractLoweringError::Display(error) => *error,
            ContractLoweringError::Control(error) => Self::from(error),
            error @ ContractLoweringError::UnsupportedMaintenanceInput(_) => {
                crate::analyze_error::AnalyzeError::unsupported_query_shape(
                    error.to_string(),
                    novarocks_sql_parser::SYNTHETIC,
                )
                .into()
            }
            ContractLoweringError::FunctionBinding(error) => Self::from(error),
            ContractLoweringError::Semantics(error) => {
                Self::CompilationSource(novarocks_failure_types::SharedFailureCause::new(error))
            }
            ContractLoweringError::ComparisonCoercion(cause) => {
                Self::CompilationSource(novarocks_failure_types::SharedFailureCause::new(cause))
            }
            ContractLoweringError::ConstantSource(cause) => Self::from(cause),
            ContractLoweringError::Unit(cause) => {
                Self::CompilationSource(novarocks_failure_types::SharedFailureCause::new(cause))
            }
            ContractLoweringError::UnsupportedWaitCycle(cause) => {
                Self::CompilationSource(novarocks_failure_types::SharedFailureCause::new(cause))
            }
            ContractLoweringError::Validation(errors)
                if errors.has(ValidationErrorCategory::ResourceLimit)
                    && !errors.has(ValidationErrorCategory::StructuralInvariant)
                    && !errors.has(ValidationErrorCategory::UnsupportedCapability) =>
            {
                Self::CompilationSource(novarocks_failure_types::SharedFailureCause::new(errors))
            }
            error => Self::Compilation(error.to_string()),
        }
    }
}

impl From<novarocks_physical_plan::FragmentStructureError> for ContractLoweringError {
    fn from(error: novarocks_physical_plan::FragmentStructureError) -> Self {
        match error {
            novarocks_physical_plan::FragmentStructureError::Control(cause) => Self::Control(cause),
            novarocks_physical_plan::FragmentStructureError::Structure(cause) => {
                Self::Validation(cause)
            }
        }
    }
}
impl From<novarocks_functions::FunctionBindingError> for ContractLoweringError {
    fn from(error: novarocks_functions::FunctionBindingError) -> Self {
        match error {
            novarocks_functions::FunctionBindingError::Control(cause) => Self::Control(cause),
            error => Self::FunctionBinding(error),
        }
    }
}
impl From<super::package_semantics::PackageSemanticsError> for ContractLoweringError {
    fn from(error: super::package_semantics::PackageSemanticsError) -> Self {
        use super::package_semantics::PackageSemanticsError;
        use novarocks_functions::{FunctionBindingError, FunctionSpecializationFailure};
        match error {
            PackageSemanticsError::FunctionSource(
                FunctionSpecializationFailure::MissingPureImplementation(overload),
            ) => Self::from(FunctionBindingError::UnavailableImplementation(overload)),
            PackageSemanticsError::FunctionSource(FunctionSpecializationFailure::Binding(
                error @ FunctionBindingError::UnavailableImplementation(_),
            )) => Self::from(error),
            super::package_semantics::PackageSemanticsError::Control(cause) => Self::Control(cause),
            super::package_semantics::PackageSemanticsError::ConstantSource(cause) => {
                Self::from(cause)
            }
            error => Self::Semantics(error),
        }
    }
}
impl From<novarocks_expression_types::UnitError> for ContractLoweringError {
    fn from(error: novarocks_expression_types::UnitError) -> Self {
        match error {
            novarocks_expression_types::UnitError::Control(cause) => Self::Control(cause),
            other => Self::Unit(other),
        }
    }
}

impl From<BuildError> for ContractLoweringError {
    fn from(error: BuildError) -> Self {
        Self::Build(error)
    }
}

impl From<novarocks_physical_plan::PlanConstructionError> for ContractLoweringError {
    fn from(error: novarocks_physical_plan::PlanConstructionError) -> Self {
        match error {
            novarocks_physical_plan::PlanConstructionError::Calls(error) => Self::from(error),
            novarocks_physical_plan::PlanConstructionError::Requests(error) => Self::from(error),
            novarocks_physical_plan::PlanConstructionError::Constants(error) => Self::from(error),
            novarocks_physical_plan::PlanConstructionError::Structure(error) => Self::from(error),
        }
    }
}

impl From<ValidationErrors> for ContractLoweringError {
    fn from(error: ValidationErrors) -> Self {
        Self::Validation(error)
    }
}

#[cfg(test)]
pub(super) mod tests;

impl From<novarocks_physical_plan::CallRequestError> for ContractLoweringError {
    fn from(error: novarocks_physical_plan::CallRequestError) -> Self {
        match error {
            novarocks_physical_plan::CallRequestError::Control(cause) => Self::Control(cause),
            other => Self::CallRequests(other),
        }
    }
}

impl From<novarocks_constant_types::ConstantTableError> for ContractLoweringError {
    fn from(error: novarocks_constant_types::ConstantTableError) -> Self {
        Self::from(novarocks_physical_plan::ConstantReferenceError::from(error))
    }
}

#[cfg(test)]
pub(super) fn pure_node_effects_for_test(
    fragment: &Fragment,
) -> BTreeMap<NodeId, NodeExpressionEffects> {
    // These fixed relational fixtures contain only literal and input reads.
    // Their expected argument effect is pure. This test setup borrows the real
    // installed unit/uses; it neither derives control nor prepares a call.
    fragment
        .nodes()
        .values()
        .filter_map(|node| {
            node.expressions.as_ref().map(|unit| {
                assert!(
                    unit.definitions().iter().all(|definition| matches!(
                        definition.kind,
                        ContractExprKind::Value(_) | ContractExprKind::Constant(_)
                    )),
                    "the pure argument fixture must declare any computed behavior explicitly"
                );
                assert!(unit.claims().is_empty());
                let summaries = unit
                    .control_flow()
                    .uses()
                    .iter()
                    .map(|(&id, invocation)| {
                        (
                            id,
                            novarocks_functions::ScopedExpressionEffects::pure_value(
                                invocation.context,
                            ),
                        )
                    })
                    .collect();
                (
                    node.id,
                    NodeExpressionEffects {
                        unit: unit.clone(),
                        summaries,
                    },
                )
            })
        })
        .collect()
}

#[cfg(test)]
pub(super) fn node_effects_with_test_summaries(
    unit: Arc<novarocks_expression_types::BoundExprSet>,
    summaries: BTreeMap<
        novarocks_scalar_types::ExpressionUseId,
        novarocks_functions::ScopedExpressionEffects,
    >,
) -> NodeExpressionEffects {
    // Direct-component tests deliberately supply missing or conservative child
    // facts to the original relation consumer. This is not a production issuer.
    NodeExpressionEffects { unit, summaries }
}
