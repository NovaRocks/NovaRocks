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
    SemanticParameterId, SemanticParameterValue, SemanticParameters,
};
use sha2::{Digest, Sha256};
use {
    novarocks_expression_types::{BoundFunction, ExprKind as ContractExprKind},
    novarocks_physical_plan::{
        AggregateBinding, AggregateCall as ContractAggregateCall, AggregateCallId,
        AggregateGrouping, AggregatePhase, AggregateSequenceId, BoundTableFunction,
        BucketOrdinalDomainProof, BuildError, ChangeEventSpec,
        ChangeStreamRoute as ContractChangeStreamRoute, ConnectorReadReference, DataRelation,
        Distribution, Edge, EdgeDestination, EdgeId, EdgeKind, EdgePartitioning, EdgeSource,
        ExprId, Fragment, FragmentBuilder, FragmentId, FragmentSink, FunctionArgumentType,
        GroupingOutput, HashDefinition, HashPartitionScheme,
        JoinDistribution as ContractJoinDistribution, JoinKey, JoinKind as ContractJoinKind,
        JoinSide as ContractJoinSide, LimitPhase, LimitSequenceId, MetadataRelation,
        MetadataRelationKind, NestLoopJoinDistribution, NodeId, NodeKind, NullOrdering,
        OrderingKey, OutputPort, PartitionCountDomain, PartitionCountParameter, PartitionTopNType,
        PhysicalProperties, PipelineDopDomain, PlanAnnotation, PlanBuilder, PlanVersionId,
        PositionShardAggregation, PositionShardInput, PositionShardOutput, PredicateGuarantee,
        PredicateGuaranteeKind, ROOT_WRITE_RESULT_SCHEMA_REVISION, Relation, RelationField,
        RequiredInputs, ResultField, ResultPort, RowCountAssertion, RowCountAssertionSpec,
        RowMultiplicity, RuntimeFilter, RuntimeFilterArtifactCapability, RuntimeFilterCompletion,
        RuntimeFilterConsumer, RuntimeFilterConsumerActivation, RuntimeFilterConsumerTarget,
        RuntimeFilterContributionKind, RuntimeFilterCoverage, RuntimeFilterCoverageNode,
        RuntimeFilterDomain, RuntimeFilterEndpoint, RuntimeFilterEqualityWitness,
        RuntimeFilterEqualityWitnessId, RuntimeFilterId, RuntimeFilterKind, RuntimeFilterLifecycle,
        RuntimeFilterLineageStep, RuntimeFilterNullSemantics, RuntimeFilterOrderKey,
        RuntimeFilterPolicy, RuntimeFilterProducer, RuntimeFilterProducerProgress,
        RuntimeFilterProducerTarget, RuntimeFilterReduction, RuntimeFilterWitnessId,
        SetOperationKind, SortDirection, SortExpr, SortMode, TableFunctionOutput,
        TopNPhase as ContractTopNPhase, TopNSequenceId, UnpivotConstant as ContractUnpivotConstant,
        UnpivotSpec, UnpivotValueMapping, ValidationErrorCategory, ValidationErrors, ValueId,
        ValueOrigin, ValueType, WRITER_MULTIPLEX_SCHEMA_REVISION,
        WindowBound as ContractWindowBound, WindowCallSpec, WindowFrame as ContractWindowFrame,
        WindowFrameExclusion, WindowFrameUnits, WindowSpec, WriterAggregateCall, WriterDerivedKind,
        WriterFinishSpec, WriterGroupedUnpivotMapping, WriterGroupedUnpivotSpec,
        WriterRelationField, WriterRelationFieldRole, WriterRelationSchema, WriterTarget,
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
    let sequences = visitor.allocate_writer_aggregate_sequences(auxiliary)?;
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
        &sequences,
        targets.take(write_target_ordinal).map_err(invalid_write)?,
    )?;
    targets.ensure_consumed().map_err(invalid_write)?;
    visitor.lower_single_writer_finish(
        writer,
        write_target_ordinal,
        auxiliary,
        &sequences,
        finish_count_mode,
    )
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
    required: Option<crate::planner::physical::required_repair_scope::ValidatedRepairScope<'p>>,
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
    let sequences = visitor.allocate_writer_aggregate_sequences(auxiliary)?;
    let LoweredChangeStreamWriters {
        writers,
        target_ordinals: ordinals,
        summary,
    } = visitor.lower_change_stream_writers(source, dag, auxiliary, &sequences, &mut targets)?;
    targets.ensure_consumed().map_err(invalid_write)?;
    visitor.lower_writer_finish(
        writers,
        ordinals,
        auxiliary,
        &sequences,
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
) -> Result<LoweredSqlPhysicalDraft, ContractLoweringError> {
    let domains = semantics
        .as_ref()
        .map(|facts| facts.domains(&plan.output_columns))
        .transpose()
        .map_err(invalid_write)?;
    let visitor = ContractLoweringVisitor::new(
        version,
        dop_domain,
        reads,
        functions,
        sealed_functions,
        constant_policy,
        control,
    )?;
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
    required_repair: Option<RequiredRepairEmission<'a>>,
    delete_verification: Option<(FragmentId, novarocks_physical_plan::SummaryOutput)>,
    input_completion: novarocks_physical_plan::FragmentInputCompletion,
    next_fragment: u32,
    constant_emission: constant_emission::SqlConstantEmission,
    /// The one hash partition space each destination fragment receives in.
    exchange_hash_schemes: BTreeMap<FragmentId, HashPartitionScheme>,
    write_stage_placements: BTreeMap<FragmentId, novarocks_physical_plan::StagePlacementPolicy>,
    next_topn_sequence: u32,
    next_limit_sequence: u32,
    next_aggregate_sequence: u32,
    next_aggregate_call: u32,
    pending_aggregate_sequences: Option<Box<[AggregateSequenceId]>>,
    pending_aggregate_sequence_used: bool,
    /// The sequence a final TopN offers to a partial one below it.
    ///
    /// A split the planner performed itself -- a partial TopN that prunes an
    /// aggregate's groups before they are shuffled -- reaches the lowering as
    /// two nodes rather than one, and they are paired here.
    pending_topn_sequence: Option<TopNSequenceId>,
    pending_topn_sequence_used: bool,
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
    edges: &'a BTreeMap<EdgeId, Edge>,
    constants: &'a novarocks_physical_plan::ConstantPools,
    parameters: &'a SemanticParameters,
    journal: &'a SqlLogicalSourceJournal,
    functions: &'a Arc<dyn crate::compiler::SqlFunctionCatalog>,
}
impl<'a> SqlRelationSourceLoan<'a> {
    pub(super) const fn fragments(&self) -> &'a BTreeMap<FragmentId, Fragment> {
        self.fragments
    }
    pub(super) const fn edges(&self) -> &'a BTreeMap<EdgeId, Edge> {
        self.edges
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
        execution_mode: crate::planner::physical::JoinExecutionMode,
        build_value: ValueId,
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
        target_edge: EdgeId,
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

fn all_of_runtime_filter_witness(witness: RuntimeFilterWitnessId) -> RuntimeFilterCoverage {
    RuntimeFilterCoverage {
        nodes: Box::from([
            RuntimeFilterCoverageNode::Witness(witness),
            RuntimeFilterCoverageNode::AllOf {
                children: Box::from([0]),
            },
        ]),
        root: 1,
    }
}

fn leaf_runtime_filter_witness(witness: RuntimeFilterWitnessId) -> RuntimeFilterCoverage {
    RuntimeFilterCoverage {
        nodes: Box::from([RuntimeFilterCoverageNode::Witness(witness)]),
        root: 0,
    }
}

fn any_of_runtime_filter_witness(witness: RuntimeFilterWitnessId) -> RuntimeFilterCoverage {
    RuntimeFilterCoverage {
        nodes: Box::from([
            RuntimeFilterCoverageNode::Witness(witness),
            RuntimeFilterCoverageNode::AnyOf {
                children: Box::from([0]),
            },
        ]),
        root: 1,
    }
}

fn join_runtime_filter_coverage(
    witness: RuntimeFilterWitnessId,
    execution_mode: crate::planner::physical::JoinExecutionMode,
) -> RuntimeFilterCoverage {
    match execution_mode {
        crate::planner::physical::JoinExecutionMode::Broadcast => {
            any_of_runtime_filter_witness(witness)
        }
        crate::planner::physical::JoinExecutionMode::Partitioned => {
            all_of_runtime_filter_witness(witness)
        }
        crate::planner::physical::JoinExecutionMode::Colocate
        | crate::planner::physical::JoinExecutionMode::Singleton => {
            leaf_runtime_filter_witness(witness)
        }
    }
}

fn fragment_inbound_edges(fragment: &Fragment) -> BTreeSet<EdgeId> {
    fragment
        .nodes()
        .values()
        .filter_map(|node| match node.kind {
            NodeKind::ExchangeSource { edge, .. } => Some(edge),
            _ => None,
        })
        .collect()
}

fn subtree_inbound_edges(fragment: &Fragment, root: NodeId) -> BTreeSet<EdgeId> {
    let mut edges = BTreeSet::new();
    let mut pending = vec![root];
    let mut visited = BTreeSet::new();
    while let Some(node_id) = pending.pop() {
        if !visited.insert(node_id) {
            continue;
        }
        let Some(node) = fragment.nodes().get(&node_id) else {
            continue;
        };
        if let NodeKind::ExchangeSource { edge, .. } = node.kind {
            edges.insert(edge);
        }
        pending.extend(node.inputs.iter().copied());
    }
    edges
}

fn direct_expression_value(
    fragment: &Fragment,
    node: NodeId,
    root: RootOrdinal,
) -> Option<ValueId> {
    novarocks_physical_plan::expression_value(fragment, node, root)
}

/// Following one input of a join that republishes the value unchanged.
///
/// Sound where removing rows from that input can only remove rows from the
/// join's output: every output row it removes carries the value the filter
/// rejected, so the filter would have removed it anyway.
fn join_output_pass_through(
    fragment: &Fragment,
    node: &novarocks_physical_plan::PhysicalNode,
    position: (FragmentId, NodeId, ValueId),
    kind: novarocks_physical_plan::JoinKind,
) -> impl Iterator<Item = (RuntimeFilterLineageStep, (FragmentId, NodeId, ValueId))> {
    [ContractJoinSide::Left, ContractJoinSide::Right]
        .into_iter()
        .filter(move |side| kind.side_only_loses_rows(*side))
        .filter_map(move |side| {
            let ordinal = side.input_ordinal();
            let input = *node.inputs.get(usize::try_from(ordinal).ok()?)?;
            fragment
                .nodes()
                .get(&input)?
                .output
                .columns
                .contains(&position.2)
                .then_some((
                    RuntimeFilterLineageStep::JoinOutputPassThrough {
                        fragment: position.0,
                        node: position.1,
                        input_ordinal: ordinal,
                    },
                    (position.0, input, position.2),
                ))
        })
}

/// What one lowered node is called, for a message that names it.
const fn lowered_node_kind_name(kind: &NodeKind) -> &'static str {
    match kind {
        NodeKind::Scan { .. } => "Scan",
        NodeKind::Values { .. } => "Values",
        NodeKind::SystemRelation { .. } => "SystemRelation",
        NodeKind::Filter { .. } => "Filter",
        NodeKind::Project { .. } => "Project",
        NodeKind::Aggregate { .. } => "Aggregate",
        NodeKind::Sort { .. } => "Sort",
        NodeKind::TopN { .. } => "TopN",
        NodeKind::Limit { .. } => "Limit",
        NodeKind::Window(_) => "Window",
        NodeKind::Repeat { .. } => "Repeat",
        NodeKind::Unpivot { .. } => "Unpivot",
        NodeKind::GenerateSeries { .. } => "GenerateSeries",
        NodeKind::TableFunction { .. } => "TableFunction",
        NodeKind::HashJoin { .. } => "HashJoin",
        NodeKind::NestLoopJoin { .. } => "NestLoopJoin",
        NodeKind::SetOp { .. } => "SetOp",
        NodeKind::AssertOneRow(_) => "AssertOneRow",
        NodeKind::ExchangeSource { .. } => "ExchangeSource",
        NodeKind::TableWriter { .. } => "TableWriter",
        NodeKind::TableFinish(_) => "TableFinish",
        NodeKind::ChangeEventExpand { .. } => "ChangeEventExpand",
        NodeKind::ContentApply(_) => "ContentApply",
        NodeKind::PositionShard(_) => "PositionShard",
        NodeKind::WriteLayoutKey { .. } => "WriteLayoutKey",
        NodeKind::PersistentGroupingHash { .. } => "PersistentGroupingHash",
    }
}

/// Where a lineage walk ran out, so a refusal can say what stopped it.
///
/// The walk is a search, so "where it stopped" is the deepest node it reached
/// that carries the value no further -- that is the node a filter would have
/// to be pushed past, and naming it is the whole diagnosis.
struct LineageDeadEnd {
    fragment: FragmentId,
    node: NodeId,
    kind: String,
    depth: usize,
}

fn runtime_filter_scan_lineage(
    fragments: &BTreeMap<FragmentId, Fragment>,
    edges: &BTreeMap<EdgeId, Edge>,
    start: (FragmentId, NodeId, ValueId),
    target: (FragmentId, NodeId, ValueId),
    dead_end: &mut Option<LineageDeadEnd>,
) -> Option<Box<[RuntimeFilterLineageStep]>> {
    fn walk(
        fragments: &BTreeMap<FragmentId, Fragment>,
        edges: &BTreeMap<EdgeId, Edge>,
        position: (FragmentId, NodeId, ValueId),
        target: (FragmentId, NodeId, ValueId),
        visited: &mut BTreeSet<(FragmentId, NodeId, ValueId)>,
        depth: usize,
        dead_end: &mut Option<LineageDeadEnd>,
    ) -> Option<Vec<RuntimeFilterLineageStep>> {
        if position == target {
            return Some(Vec::new());
        }
        if !visited.insert(position) {
            return None;
        }
        let fragment = fragments.get(&position.0)?;
        let node = fragment.nodes().get(&position.1)?;
        let candidates = match &node.kind {
            NodeKind::Filter { .. } if node.inputs.len() == 1 => vec![(
                RuntimeFilterLineageStep::FilterPassThrough {
                    fragment: position.0,
                    node: position.1,
                    input_ordinal: 0,
                },
                (position.0, node.inputs[0], position.2),
            )],
            NodeKind::Sort {
                mode: SortMode::Global | SortMode::Analytic { .. },
                ..
            } if node.inputs.len() == 1 => vec![(
                RuntimeFilterLineageStep::SortPassThrough {
                    fragment: position.0,
                    node: position.1,
                    input_ordinal: 0,
                },
                (position.0, node.inputs[0], position.2),
            )],
            NodeKind::Project { expressions } if node.inputs.len() == 1 => node
                .output
                .columns
                .iter()
                .enumerate()
                .filter(|(_, output)| **output == position.2)
                .filter_map(|(ordinal, _)| {
                    let (expression, output) = expressions.get(ordinal)?;
                    if *output != position.2 {
                        return None;
                    }
                    let source = direct_expression_value(fragment, node.id, *expression)?;
                    Some((
                        RuntimeFilterLineageStep::ProjectIdentity {
                            fragment: position.0,
                            node: position.1,
                            output_ordinal: u32::try_from(ordinal).ok()?,
                        },
                        (position.0, node.inputs[0], source),
                    ))
                })
                .collect(),
            NodeKind::HashJoin {
                kind, condition, ..
            } if node.inputs.len() == 2
                && (kind.key_filter_reaches_side(ContractJoinSide::Left)
                    || kind.key_filter_reaches_side(ContractJoinSide::Right)) =>
            {
                let into_left = kind.key_filter_reaches_side(ContractJoinSide::Left);
                let into_right = kind.key_filter_reaches_side(ContractJoinSide::Right);
                condition
                    .keys()
                    .iter()
                    .enumerate()
                    .filter(|(_, key)| !key.null_safe)
                    .flat_map(move |(ordinal, key)| {
                        let left = novarocks_physical_plan::join_key_source_value(
                            fragment, node.id, key.left,
                        );
                        let right = novarocks_physical_plan::join_key_source_value(
                            fragment, node.id, key.right,
                        );
                        [
                            (ContractJoinSide::Left, left),
                            (ContractJoinSide::Right, right),
                        ]
                        .into_iter()
                        .filter(move |(_, value)| *value == Some(position.2))
                        .flat_map(move |(source_side, _)| {
                            [
                                (ContractJoinSide::Left, left),
                                (ContractJoinSide::Right, right),
                            ]
                            .into_iter()
                            .filter(move |(target_side, _)| match target_side {
                                ContractJoinSide::Left => into_left,
                                ContractJoinSide::Right => into_right,
                            })
                            .filter_map(
                                move |(target_side, target_value)| {
                                    Some((
                                        RuntimeFilterLineageStep::JoinEquality {
                                            fragment: position.0,
                                            node: position.1,
                                            key_ordinal: u32::try_from(ordinal).ok()?,
                                            source_side,
                                            target_side,
                                        },
                                        (
                                            position.0,
                                            node.inputs[usize::try_from(
                                                target_side.input_ordinal(),
                                            )
                                            .ok()?],
                                            target_value?,
                                        ),
                                    ))
                                },
                            )
                        })
                    })
                    .chain(join_output_pass_through(fragment, node, position, *kind))
                    .collect()
            }
            // A join that admits no key filter still republishes its inputs'
            // values, and following one of those is a weaker claim.
            NodeKind::HashJoin { kind, .. } | NodeKind::NestLoopJoin { kind, .. }
                if node.inputs.len() == 2 =>
            {
                join_output_pass_through(fragment, node, position, *kind).collect()
            }
            NodeKind::Aggregate { group_by, .. } if node.inputs.len() == 1 => group_by
                .iter()
                .enumerate()
                .filter(|(_, (_, output))| *output == position.2)
                .filter_map(|(ordinal, (expression, _))| {
                    Some((
                        RuntimeFilterLineageStep::AggregateGroupKey {
                            fragment: position.0,
                            node: position.1,
                            group_key_ordinal: u32::try_from(ordinal).ok()?,
                        },
                        (
                            position.0,
                            node.inputs[0],
                            direct_expression_value(fragment, node.id, *expression)?,
                        ),
                    ))
                })
                .collect(),
            NodeKind::SetOp {
                kind: SetOperationKind::UnionAll,
                input_mappings,
            } => node
                .output
                .columns
                .iter()
                .enumerate()
                .filter(|(_, output)| **output == position.2)
                .flat_map(|(output_ordinal, _)| {
                    node.inputs
                        .iter()
                        .zip(input_mappings)
                        .enumerate()
                        .filter_map(move |(input_ordinal, (input, mapping))| {
                            Some((
                                RuntimeFilterLineageStep::UnionAllBranch {
                                    fragment: position.0,
                                    node: position.1,
                                    input_ordinal: u32::try_from(input_ordinal).ok()?,
                                    output_ordinal: u32::try_from(output_ordinal).ok()?,
                                },
                                (position.0, *input, *mapping.get(output_ordinal)?),
                            ))
                        })
                })
                .collect(),
            NodeKind::ExchangeSource { edge, imports } => imports
                .iter()
                .enumerate()
                .filter(|(_, (_, destination))| *destination == position.2)
                .filter_map(|(ordinal, (source, _))| {
                    let edge_contract = edges.get(edge)?;
                    let source_fragment = fragments.get(&edge_contract.source.fragment)?;
                    Some((
                        RuntimeFilterLineageStep::ExchangeMapping {
                            edge: *edge,
                            mapping_ordinal: u32::try_from(ordinal).ok()?,
                        },
                        (source_fragment.id(), source_fragment.root(), *source),
                    ))
                })
                .collect(),
            _ => Vec::new(),
        };
        if candidates.is_empty()
            && dead_end
                .as_ref()
                .is_none_or(|deepest| depth > deepest.depth)
        {
            *dead_end = Some(LineageDeadEnd {
                fragment: position.0,
                node: position.1,
                kind: match &node.kind {
                    // A join's kind is what decides whether a filter may be
                    // carried past it, so the message says which one.
                    NodeKind::HashJoin { kind, .. } | NodeKind::NestLoopJoin { kind, .. } => {
                        format!("{} {kind:?}", lowered_node_kind_name(&node.kind))
                    }
                    other => lowered_node_kind_name(other).to_string(),
                },
                depth,
            });
        }
        for (step, next) in candidates {
            let mut candidate_visited = visited.clone();
            if let Some(mut suffix) = walk(
                fragments,
                edges,
                next,
                target,
                &mut candidate_visited,
                depth + 1,
                dead_end,
            ) {
                suffix.insert(0, step);
                return Some(suffix);
            }
        }
        None
    }

    walk(
        fragments,
        edges,
        start,
        target,
        &mut BTreeSet::new(),
        0,
        dead_end,
    )
    .map(Vec::into_boxed_slice)
}

fn materialize_runtime_filter(
    legacy_id: i32,
    build: &PendingRuntimeFilterBuild,
    probes: &[PendingRuntimeFilterProbe],
    fragments: &BTreeMap<FragmentId, Fragment>,
    edges: &BTreeMap<EdgeId, Edge>,
    work: &mut CompileCheckpoints<'_>,
) -> Result<RuntimeFilter, ContractLoweringError> {
    let id = runtime_filter_id(legacy_id)?;
    let placement = runtime_filter_placement(legacy_id, build, probes)?;
    let witness = RuntimeFilterWitnessId::new(id.get());
    let policy = RuntimeFilterPolicy {
        max_contribution_bytes: 1024,
        max_artifact_bytes: crate::planner::distributed::RUNTIME_FILTER_ARTIFACT_BYTES,
        deadline_ms: 30_000,
        max_retries: 3,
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
            target_edge,
        } => {
            let [PendingRuntimeFilterConsumerPlacement::Scan(target)] =
                placement.consumers.as_slice()
            else {
                return Err(invalid(
                    "content demand has no exact target scan field".into(),
                ));
            };
            let producer = &fragments[fragment];
            let weighted_input = producer.nodes()[node].inputs[0];
            let build_edges = subtree_inbound_edges(producer, weighted_input);
            let non_build_edges = fragment_inbound_edges(producer)
                .difference(&build_edges)
                .copied()
                .collect();
            let coverage = all_of_runtime_filter_witness(witness);
            Ok(RuntimeFilter {
                id,
                kind: RuntimeFilterKind::InList,
                domain: RuntimeFilterDomain::Membership {
                    ty: producer.values()[weighted].ty.clone(),
                    null_semantics: RuntimeFilterNullSemantics::NullSafeEqual,
                },
                lifecycle: RuntimeFilterLifecycle::CompleteOnce,
                reduction: RuntimeFilterReduction::SetUnion,
                availability_coverage: coverage.clone(),
                terminal_coverage: coverage,
                equality_witnesses: Box::default(),
                producers: Box::new([RuntimeFilterProducer {
                    witness,
                    endpoint: RuntimeFilterEndpoint {
                        fragment: *fragment,
                        node: *node,
                        values: Box::new([*weighted]),
                    },
                    apply_point: novarocks_physical_plan::RuntimeFilterApplyPoint::NodeInput {
                        input_ordinal: 0,
                    },
                    contribution_kinds: Box::new([
                        RuntimeFilterContributionKind::ValueDomainDelta,
                        RuntimeFilterContributionKind::ProducerClosed,
                    ]),
                    completion: RuntimeFilterCompletion::ProducerClosed,
                    progress: RuntimeFilterProducerProgress {
                        build_edges: build_edges.into_iter().collect(),
                        non_build_edges,
                    },
                    target: RuntimeFilterProducerTarget::ContentDemand {
                        content_ordinal: *content_ordinal,
                    },
                }]),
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
                    target: RuntimeFilterConsumerTarget::ContentDemandScanField {
                        producer: witness,
                        lineage: Box::new([RuntimeFilterLineageStep::ExchangeMapping {
                            edge: *target_edge,
                            mapping_ordinal: *content_ordinal,
                        }]),
                    },
                }]),
                policy,
            })
        }
        PendingRuntimeFilterBuild::Join {
            fragment,
            node,
            key_ordinal,
            build_side,
            execution_mode,
            build_value,
            probe_value,
            null_semantics,
        } => {
            let producer_fragment = fragments
                .get(fragment)
                .ok_or_else(|| invalid("producer fragment is absent".to_string()))?;
            let join = producer_fragment
                .nodes()
                .get(node)
                .ok_or_else(|| invalid("producer join is absent".to_string()))?;
            let build_root = join.inputs[usize::try_from(build_side.input_ordinal()).unwrap()];
            let probe_root =
                join.inputs[usize::try_from(build_side.opposite().input_ordinal()).unwrap()];
            let build_edges = subtree_inbound_edges(producer_fragment, build_root);
            let non_build_edges = fragment_inbound_edges(producer_fragment)
                .difference(&build_edges)
                .copied()
                .collect::<BTreeSet<_>>();
            let equality = RuntimeFilterEqualityWitnessId::new(id.get());
            let coverage = join_runtime_filter_coverage(witness, *execution_mode);
            let mut consumers = Vec::new();
            for consumer in &placement.consumers {
                let PendingRuntimeFilterConsumerPlacement::Scan(probe) = consumer else {
                    continue;
                };
                let mut dead_end = None;
                let lineage = runtime_filter_scan_lineage(
                    fragments,
                    edges,
                    (*fragment, probe_root, *probe_value),
                    (probe.fragment, probe.node, probe.value),
                    &mut dead_end,
                )
                .ok_or_else(|| {
                    invalid(match dead_end {
                        Some(stop) => format!(
                            "scan probe lacks an exact ValueId lineage: it stops at fragment {} node {} ({})",
                            stop.fragment.get(),
                            stop.node.get(),
                            stop.kind
                        ),
                        None => "scan probe lacks an exact ValueId lineage".to_string(),
                    })
                })?;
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
                    target: RuntimeFilterConsumerTarget::ScanField { equality, lineage },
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
                    target: RuntimeFilterConsumerTarget::JoinProbeKey { equality },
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
                kind: RuntimeFilterKind::InList,
                domain: RuntimeFilterDomain::Membership {
                    ty,
                    null_semantics: *null_semantics,
                },
                lifecycle: RuntimeFilterLifecycle::CompleteOnce,
                reduction: RuntimeFilterReduction::SetUnion,
                availability_coverage: coverage.clone(),
                terminal_coverage: coverage,
                equality_witnesses: Box::from([RuntimeFilterEqualityWitness {
                    id: equality,
                    fragment: *fragment,
                    join: *node,
                    key_ordinal: *key_ordinal,
                    domain_side: *build_side,
                }]),
                producers: Box::from([RuntimeFilterProducer {
                    witness,
                    endpoint: RuntimeFilterEndpoint {
                        fragment: *fragment,
                        node: *node,
                        values: Box::from([*build_value]),
                    },
                    apply_point: novarocks_physical_plan::RuntimeFilterApplyPoint::NodeInput {
                        input_ordinal: build_side.input_ordinal(),
                    },
                    contribution_kinds: Box::from([
                        RuntimeFilterContributionKind::ValueDomainDelta,
                        RuntimeFilterContributionKind::ProducerClosed,
                    ]),
                    completion: RuntimeFilterCompletion::ProducerClosed,
                    progress: RuntimeFilterProducerProgress {
                        build_edges: build_edges.into_iter().collect(),
                        non_build_edges: non_build_edges.into_iter().collect(),
                    },
                    target: RuntimeFilterProducerTarget::JoinBuildKey { equality },
                }]),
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
            let coverage = leaf_runtime_filter_witness(witness);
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
            let mut matching_topn = Vec::new();
            for candidate in producer_fragment.nodes().values() {
                work.step()?;
                let NodeKind::TopN {
                    order_by,
                    limit: frozen_limit,
                    offset,
                    phase,
                    reduction,
                } = &candidate.kind
                else {
                    continue;
                };
                if candidate.inputs.as_ref() != [*node]
                    || !matches!(phase, ContractTopNPhase::Partial { .. })
                    || order_by.len() != 1
                    || direct_expression_value(producer_fragment, candidate.id, order_by[0].expr)
                        != Some(group_output)
                    || *frozen_limit != u64::from(*limit)
                    || *offset != 0
                    || order_by[0].direction != *direction
                    || order_by[0].null_ordering != *null_ordering
                {
                    continue;
                }
                let parent_matches = match reduction {
                    novarocks_physical_plan::TopNReduction::Rows => true,
                    novarocks_physical_plan::TopNReduction::GroupedStates { .. } => {
                        novarocks_physical_plan::aggregate_topn_grouped_parent_matches_observed(
                            producer_fragment,
                            aggregate,
                            candidate,
                            work,
                        )?
                    }
                };
                if parent_matches {
                    matching_topn.push((candidate.id, *phase));
                }
            }
            work.flush()?;
            let [(topn, phase)] = matching_topn.as_slice() else {
                return Err(invalid(
                    "Aggregate TopN producer lacks one exact partial TopN parent".to_string(),
                ));
            };
            let input_root = *aggregate
                .inputs
                .first()
                .ok_or_else(|| invalid("producer aggregate has no input".to_string()))?;
            let input_edges = subtree_inbound_edges(producer_fragment, input_root);
            let mut consumers = Vec::new();
            for consumer in &placement.consumers {
                let PendingRuntimeFilterConsumerPlacement::Scan(probe) = consumer else {
                    unreachable!("Aggregate TopN placement accepts only scan endpoints")
                };
                let mut dead_end = None;
                let lineage = runtime_filter_scan_lineage(
                    fragments,
                    edges,
                    (*fragment, input_root, *input_value),
                    (probe.fragment, probe.node, probe.value),
                    &mut dead_end,
                )
                .ok_or_else(|| {
                    invalid(match dead_end {
                        Some(stop) => format!(
                            "Aggregate TopN probe lacks exact ValueId lineage: it stops at fragment {} node {} ({})",
                            stop.fragment.get(),
                            stop.node.get(),
                            stop.kind
                        ),
                        None => "Aggregate TopN probe lacks exact ValueId lineage".to_string(),
                    })
                })?;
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
                    target: RuntimeFilterConsumerTarget::AggregateTopNScanField {
                        producer: witness,
                        lineage,
                    },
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
                kind: RuntimeFilterKind::MinMax,
                domain: RuntimeFilterDomain::Ordered {
                    key: RuntimeFilterOrderKey {
                        ty,
                        direction: *direction,
                        null_ordering: *null_ordering,
                    },
                    inclusive: true,
                    comparator: OrderedComparisonAlgorithm::ScalarOrderV1,
                },
                lifecycle: RuntimeFilterLifecycle::MonotonicUpdates,
                reduction: RuntimeFilterReduction::TightenOrderedBound,
                availability_coverage: coverage.clone(),
                terminal_coverage: coverage,
                equality_witnesses: Box::default(),
                producers: Box::from([RuntimeFilterProducer {
                    witness,
                    endpoint: RuntimeFilterEndpoint {
                        fragment: *fragment,
                        node: *node,
                        values: Box::from([*input_value]),
                    },
                    apply_point: novarocks_physical_plan::RuntimeFilterApplyPoint::NodeInput {
                        input_ordinal: 0,
                    },
                    contribution_kinds: Box::from([
                        RuntimeFilterContributionKind::OrderedBoundUpdate,
                        RuntimeFilterContributionKind::ProducerClosed,
                    ]),
                    completion: RuntimeFilterCompletion::ProducerClosed,
                    progress: RuntimeFilterProducerProgress {
                        build_edges: input_edges.into_iter().collect(),
                        non_build_edges: Box::default(),
                    },
                    target: RuntimeFilterProducerTarget::AggregateTopNKey {
                        group_key_ordinal: *group_key_ordinal,
                        topn: *topn,
                        phase: *phase,
                        order_key_ordinal: 0,
                        limit: u64::from(*limit),
                        offset: 0,
                        direction: *direction,
                        null_ordering: *null_ordering,
                    },
                }]),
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
            next_topn_sequence: 1,
            next_limit_sequence: 1,
            next_aggregate_sequence: 1,
            next_aggregate_call: 0,
            pending_aggregate_sequences: None,
            pending_aggregate_sequence_used: false,
            pending_topn_sequence: None,
            pending_topn_sequence_used: false,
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
            cte_producers: BTreeMap::new(),
            cte_estimates: BTreeMap::new(),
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
        input_ordinal: usize,
        mapping_ordinal: usize,
    ) -> Result<bool, ContractLoweringError> {
        let present = self
            .call_sources
            .state_sources
            .contains_observed(source, &mut self.work)
            .map_err(Self::state_source_error)?;
        if !present {
            return Ok(false);
        }
        let input_ordinal = checked_ordinal("aggregate state input", input_ordinal)?;
        let mapping_ordinal = checked_ordinal("aggregate state mapping", mapping_ordinal)?;
        links
            .len()
            .checked_add(1)
            .ok_or(CompileControlError::ResourceExhausted)?;
        self.work.flush()?;
        links
            .try_reserve(1)
            .map_err(|_| CompileControlError::ResourceExhausted)?;
        links.push(AggregateStateLink {
            input_ordinal,
            mapping_ordinal,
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
                        completions: &self.completions,
                        edges: &self.edges,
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
                let fragment = builder.finish_structure(
                    root,
                    sink,
                    dop_domain,
                    novarocks_physical_plan::PlanLimits::FROZEN,
                    self.control,
                    placement,
                )?;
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
            // repaired from a selected signature or an aggregate sequence.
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
                    &self.edges,
                    &mut self.work,
                )
            })
            .collect::<Result<Vec<_>, _>>()?;
        if let Some(scope) = &self.required_repair {
            filters.push(scope.materialize(fragments)?);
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
            PhysicalPlanKind::Unpivot(unpivot) => self.lower_unpivot(plan, unpivot),
            PhysicalPlanKind::Limit(limit) => self.lower_limit(plan, limit),
            PhysicalPlanKind::Sort(sort) => self.lower_sort(plan, sort),
            PhysicalPlanKind::TopN(topn) => self.lower_topn(plan, topn),
            PhysicalPlanKind::AssertOneRow(assertion) => self.lower_assertion(plan, assertion),
            PhysicalPlanKind::GenerateSeries(series) => self.lower_generate_series(plan, series),
            PhysicalPlanKind::Repeat(repeat) => self.lower_repeat(plan, repeat),
            PhysicalPlanKind::Window(window) => self.lower_window(plan, window),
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
            let value = lowered.columns.get(&column).copied().ok_or_else(|| {
                ContractLoweringError::InvalidRuntimeFilter {
                    id: intent.filter_id,
                    detail: format!("probe ColumnId {} has no lowered ValueId", column.0),
                }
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
        let value = match &plan.stats.cost_estimate {
            Some(cost) => format!(
                "rows={}, cpu={}, memory={}, network={}",
                plan.stats.output_row_count, cost.cpu_cost, cost.memory_cost, cost.network_cost
            ),
            None => format!("rows={}", plan.stats.output_row_count),
        };
        self.plan_builder.add_annotation(PlanAnnotation {
            subject,
            key: "optimizer.statistics".into(),
            value: value.into_boxed_str(),
        });
        if let Some(decision) = &plan.stats.broadcast_decision {
            self.plan_builder.add_annotation(PlanAnnotation {
                subject,
                key: "optimizer.broadcast".into(),
                value: format!(
                    "verdict={}, forced={}, build_bytes={}, hash_table_bytes={}, backends={}, fanout_bytes={}, per_node_budget_bytes={}, risk_multiplier={}",
                    if decision.feasible { "feasible" } else { "infeasible" },
                    decision.forced,
                    decision.build_bytes,
                    decision.hash_table_bytes,
                    decision.effective_backend_count,
                    decision.risk_adj_fanout_bytes,
                    decision.per_node_budget_bytes,
                    decision.risk_multiplier
                )
                .into_boxed_str(),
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
                    value: bounded_display_name(display_name),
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
            let value = self.fragment_mut().value(target.output[ordinal]).ok_or(
                ContractLoweringError::IdentitySpaceExhausted("content target value"),
            )?;
            let ValueOrigin::ExchangeImport {
                edge: target_edge, ..
            } = value.origin
            else {
                return Err(invalid_write(
                    "content demand target requires its original exchange".into(),
                ));
            };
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
                    target_edge,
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
        if producer_root.fragment != producer_fragment {
            return Err(ContractLoweringError::UnexpectedFragment {
                node: "CTEProduce",
                expected: producer_fragment,
                actual: producer_root.fragment,
            });
        }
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

    fn allocate_topn_sequence(&mut self) -> Result<TopNSequenceId, ContractLoweringError> {
        let sequence = TopNSequenceId::new(self.next_topn_sequence);
        self.next_topn_sequence = self.next_topn_sequence.checked_add(1).ok_or(
            ContractLoweringError::IdentitySpaceExhausted("TopN sequence"),
        )?;
        Ok(sequence)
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

        let mut predicate_expressions = Vec::with_capacity(scan.predicates.len());
        for predicate in &scan.predicates {
            if *predicate.value_type.data_type() != DataType::Boolean {
                return Err(ContractLoweringError::PredicateIsNotBoolean {
                    actual: predicate.value_type.data_type().clone(),
                });
            }
            let definition = self.lower_expression(node, predicate, &columns)?;
            predicate_expressions.push(self.root_definition(
                node,
                definition,
                EvaluationDemand::TruthOnly,
                RootScope::Port(0),
            )?);
        }
        let mut guarantee_by_occurrence = BTreeMap::new();
        let residual_only_offers = contract
            .request
            .predicates()
            .iter()
            .filter(|predicate| {
                !predicate.exact_eligible()
                    || predicate
                        .constraint()
                        .summary()
                        .domains()
                        .is_some_and(|domains| {
                            domains.values().any(|domain| {
                                matches!(
                                    domain.value_type(),
                                    novarocks_connector_types::ConnectorValueType::Temporal(_)
                                )
                            })
                        })
            })
            .map(|predicate| predicate.occurrence().get())
            .collect::<BTreeSet<_>>();
        for predicate in &contract.predicates {
            let occurrence = predicate.occurrence().get();
            if guarantee_by_occurrence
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
        let mut guarantees = Vec::with_capacity(guarantee_by_occurrence.len());
        let mut residuals = Vec::new();
        for (ordinal, expression) in predicate_expressions.iter().copied().enumerate() {
            let occurrence =
                u32::try_from(ordinal).map_err(|_| ContractLoweringError::OrdinalOverflow {
                    context: "Scan predicate occurrence",
                    ordinal,
                })?;
            match guarantee_by_occurrence.remove(&occurrence) {
                Some(PredicateGuaranteeKind::PruningOnly)
                    if residual_only_offers.contains(&occurrence) =>
                {
                    // The frozen connector scan carries the pruning constraint.
                    // A composite root or a widening conversion cannot be
                    // represented by an atomic physical guarantee.
                    residuals.push(expression);
                }
                Some(kind) => {
                    guarantees.push(PredicateGuarantee {
                        predicate: expression,
                        kind,
                    });
                    if kind == PredicateGuaranteeKind::PruningOnly {
                        residuals.push(expression);
                    }
                }
                None => residuals.push(expression),
            }
        }
        if let Some((occurrence, _)) = guarantee_by_occurrence.first_key_value() {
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
                    predicate_guarantees: guarantees.into_boxed_slice(),
                    provided_properties: properties.clone(),
                    coverage_evidence: contract.coverage_evidence,
                })
            }
            _ => Relation::Data(DataRelation {
                read: contract.read,
                selection_digest: contract.selection_digest,
                schema: relation_schema.into_boxed_slice(),
                predicate_guarantees: guarantees.into_boxed_slice(),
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

    fn allocate_aggregate_sequence(
        &mut self,
    ) -> Result<AggregateSequenceId, ContractLoweringError> {
        let sequence = AggregateSequenceId::new(self.next_aggregate_sequence);
        self.next_aggregate_sequence = self.next_aggregate_sequence.checked_add(1).ok_or(
            ContractLoweringError::IdentitySpaceExhausted("aggregate sequence"),
        )?;
        Ok(sequence)
    }

    fn allocate_aggregate_call(&mut self) -> Result<AggregateCallId, ContractLoweringError> {
        let call = AggregateCallId::new(self.next_aggregate_call);
        self.next_aggregate_call = self.next_aggregate_call.checked_add(1).ok_or(
            ContractLoweringError::IdentitySpaceExhausted("aggregate call"),
        )?;
        Ok(call)
    }

    fn allocate_writer_aggregate_sequences(
        &mut self,
        auxiliary: &WriterAuxiliaryPlan,
    ) -> Result<BTreeMap<u32, AggregateSequenceId>, ContractLoweringError> {
        auxiliary
            .final_plan()
            .calls()
            .iter()
            .map(|call| {
                Ok((
                    call.intermediate_input_slot_id(),
                    self.allocate_aggregate_sequence()?,
                ))
            })
            .collect()
    }

    fn lower_ordinary_write_layout(
        &mut self,
        source: LoweredNode,
        mut write: SqlWritePlanInput,
    ) -> Result<(LoweredNode, SqlWritePlanInput), ContractLoweringError> {
        let ConnectorWriteLayoutPreference::PartitionAffinity { inputs, recipe } =
            &write.write_layout
        else {
            return Ok((source, write));
        };
        require_single_copy_input("WriteLayoutKey", &source.properties)?;
        let projected = self.lower_writer_projection(source, &write)?;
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
        let source_types = projected
            .output
            .iter()
            .map(|value| self.value_declared_type_in(projected.fragment, *value))
            .collect::<Result<Vec<_>, _>>()?;
        let edge = self.plan_builder.reserve_edge_id()?;
        let writer_fragment = self.allocate_fragment()?;
        self.write_stage_placements.insert(
            writer_fragment,
            novarocks_physical_plan::StagePlacementPolicy::Spread {
                max_instances: None,
            },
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
        let partitioning = self.write_layout_partitioning(writer_fragment, edge, source_key)?;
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
        sequences: &BTreeMap<u32, AggregateSequenceId>,
        handle: novarocks_connector_types::ConnectorEncodedPayload,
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
                let sequence = sequences
                    .get(&call.intermediate_slot_id())
                    .copied()
                    .ok_or_else(|| invalid_write("writer aggregate sequence is missing".into()))?;
                let phase = AggregatePhase::Partial { sequence };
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
                let domain_matches = state.same_value_domain_observed(&output_type, || {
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
        sequences: &BTreeMap<u32, AggregateSequenceId>,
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
                ConnectorWriteLayoutPreference::None => {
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
                sequences,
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
                sequences,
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
        sequences: &BTreeMap<u32, AggregateSequenceId>,
        count_mode: novarocks_physical_plan::FinishCountMode,
    ) -> Result<LoweredSqlPhysicalDraft, ContractLoweringError> {
        self.lower_writer_finish(
            vec![writer],
            Box::from([ordinal]),
            auxiliary,
            sequences,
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
        sequences: &BTreeMap<u32, AggregateSequenceId>,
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
        let root_schema = RootWriteResultSchema::new();
        let relation = self.writer_relation_schema(
            finish,
            root_schema.contract_version(),
            root_schema.arrow_schema().fields(),
            &root_schema.slot_ids(),
            None,
        )?;
        let LoweredWriterRelation {
            schema: output_schema,
            output,
            values_by_slot: output_slots,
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
                let sequence = sequences
                    .get(&call.intermediate_input_slot_id())
                    .copied()
                    .ok_or_else(|| invalid_write("final aggregate sequence is missing".into()))?;
                let phase = AggregatePhase::Final { sequence };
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
        let grouped_unpivot = auxiliary
            .final_plan()
            .unpivot()
            .map(
                |unpivot| -> Result<WriterGroupedUnpivotSpec, ContractLoweringError> {
                    let grouping_input = input_slots
                        .get(&unpivot.grouping_input_slot_id())
                        .copied()
                        .ok_or_else(|| {
                            invalid_write("writer grouping input slot is unknown".into())
                        })?;
                    let grouping_output = self.fragment_mut().add_value(
                        ValueType::new(DataType::Int32, false),
                        ValueOrigin::WriterDerived {
                            writer_node: finish,
                            kind: WriterDerivedKind::GroupingKey,
                        },
                    )?;
                    let passthrough_output = output_slots
                        .get(&unpivot.passthrough_output_slot_id())
                        .copied()
                        .ok_or_else(|| {
                            invalid_write("writer passthrough output slot is unknown".into())
                        })?;
                    let value_output = output_slots
                        .get(&unpivot.value_output_slot_id())
                        .copied()
                        .ok_or_else(|| {
                        invalid_write("writer value output slot is unknown".into())
                    })?;
                    let literal_outputs = unpivot
                        .literal_output_slot_ids()
                        .iter()
                        .map(|slot| {
                            output_slots.get(slot).copied().ok_or_else(|| {
                                invalid_write("writer literal output slot is unknown".into())
                            })
                        })
                        .collect::<Result<Vec<_>, _>>()?;
                    let mappings = unpivot
                        .mappings()
                        .iter()
                        .map(|mapping| {
                            let input = final_values_by_slot
                                .get(&mapping.input_value_slot_id())
                                .copied()
                                .ok_or_else(|| {
                                    invalid_write("writer Unpivot input slot is unknown".into())
                                })?;
                            let constants = mapping
                                .constants()
                                .iter()
                                .map(|constant| match constant {
                                    crate::analysis::UnpivotConstant::Scalar(expression) => {
                                        let definition = self.lower_expression(
                                            finish,
                                            expression,
                                            &BTreeMap::new(),
                                        )?;
                                        Ok(ContractUnpivotConstant::Scalar(self.root_definition(
                                            finish,
                                            definition,
                                            EvaluationDemand::Value,
                                            RootScope::Port(0),
                                        )?))
                                    }
                                    crate::analysis::UnpivotConstant::Int32List(_)
                                    | crate::analysis::UnpivotConstant::Utf8Map(_) => {
                                        self.author_unpivot_collection(constant)
                                    }
                                })
                                .collect::<Result<Vec<_>, ContractLoweringError>>()?;
                            Ok(WriterGroupedUnpivotMapping {
                                write_target_ordinal: mapping.target(),
                                input,
                                constants: constants.into_boxed_slice(),
                            })
                        })
                        .collect::<Result<Vec<_>, ContractLoweringError>>()?;
                    let statistics_target_ordinals = unpivot
                        .mappings()
                        .iter()
                        .map(|mapping| mapping.target())
                        .collect::<BTreeSet<_>>()
                        .into_iter()
                        .collect::<Vec<_>>()
                        .into_boxed_slice();
                    Ok(WriterGroupedUnpivotSpec {
                        statistics_target_ordinals,
                        grouping_input,
                        grouping_output,
                        passthrough_output,
                        value_output,
                        literal_outputs: literal_outputs.into_boxed_slice(),
                        mappings: mappings.into_boxed_slice(),
                        max_output_rows: u64::try_from(unpivot.max_output_rows()).map_err(
                            |_| invalid_write("writer Unpivot row bound is outside u64".into()),
                        )?,
                        max_output_bytes: u64::try_from(unpivot.max_output_bytes()).map_err(
                            |_| invalid_write("writer Unpivot byte bound is outside u64".into()),
                        )?,
                    })
                },
            )
            .transpose()?;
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
                grouped_unpivot,
            }),
        )?;
        let fields = root_schema
            .arrow_schema()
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
        self.work.step()?;
        let lowered = self.lower_cte_consume(plan, consume, layout)?;
        self.record_runtime_filter_probes(plan, &lowered)?;
        self.annotate_node(plan, &lowered)?;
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
        if source.fragment != source_fragment {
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
                    let ty = published_value_type(&value_type(column), &sent);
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

        let partitioning = exchange_partitioning(layout, &source.columns, &columns)?;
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
        let kind = lower_join_kind(join.join_type);
        if matches!(
            kind,
            ContractJoinKind::NullAwareLeftAnti | ContractJoinKind::LeftMark
        ) != join.condition.is_null_aware()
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
        let build_side = match join.build_side {
            PhysicalHashJoinBuildSide::Left => ContractJoinSide::Left,
            PhysicalHashJoinBuildSide::Right => ContractJoinSide::Right,
        };
        let distribution = resolve_hash_join_distribution(join)?;

        // A partitioned join's two inputs stand in one partition space. An
        // input that already stands in one names it -- two subqueries
        // aggregated on the key they are joined by arrive that way -- and the
        // side still to be shuffled is sent into that same space. Only when
        // neither side arrives partitioned does the join open a space of its
        // own.
        let join_hash = if join.condition.keys().iter().any(|condition| {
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
                        self.lower_redistribute(child, redistribute, Some(scheme.clone()))?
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
        let mut left_key_values = Vec::with_capacity(join.condition.keys().len());
        let mut right_key_values = Vec::with_capacity(join.condition.keys().len());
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
            let (left_expr, right_expr) = if condition.match_relation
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
            if ordinal < join.condition.keys().len() {
                left_key_values.push(left_value);
                right_key_values.push(right_value);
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
                let demand = if join.condition.is_null_aware() {
                    EvaluationDemand::Value
                } else {
                    EvaluationDemand::TruthOnly
                };
                self.root_definition(node, definition, demand, RootScope::AllPorts)
            })
            .transpose()?;
        let lowered_output = self.lower_join_outputs(
            node,
            JoinOutputRequest {
                mark_column: match join.join_type {
                    crate::common::JoinKind::LeftMark { mark } => Some(mark),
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
        let output_distribution =
            novarocks_physical_plan::retain_join_distribution_keys(output_distribution, &output);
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
                    novarocks_physical_plan::HashJoinCondition::NullAwareEqual { .. } => {
                        novarocks_physical_plan::HashJoinCondition::NullAwareEqual {
                            value_equal_keys: keys.into_boxed_slice(),
                            scope_keys: scope_keys.into_boxed_slice(),
                            eligibility: residual,
                        }
                    }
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
            if join.execution_mode != Some(intent.execution_mode) {
                return Err(ContractLoweringError::InvalidRuntimeFilter {
                    id: intent.filter_id,
                    detail: "producer execution mode differs from the frozen join mode".to_string(),
                });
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
            if identity_column_ref(&intent.build_expr) != identity_column_ref(expected_build_expr)
                || identity_column_ref(&intent.probe_expr)
                    != identity_column_ref(expected_probe_expr)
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
                execution_mode: intent.execution_mode,
                build_value,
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
                        distribution: left.properties.distribution.clone(),
                        row_multiplicity: RowMultiplicity::SingleCopy,
                        ordering: Box::default(),
                    },
                    PhysicalProperties {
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
        let kind = lower_join_kind(join.join_type);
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
                let demand = if matches!(
                    kind,
                    ContractJoinKind::NullAwareLeftAnti | ContractJoinKind::LeftMark
                ) {
                    EvaluationDemand::Value
                } else {
                    EvaluationDemand::TruthOnly
                };
                self.root_definition(node, definition, demand, RootScope::AllPorts)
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
            PlanSetOpKind::Except => SetOperationKind::Except,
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
            SetOperationKind::Intersect | SetOperationKind::Except => {
                self.lower_comparison_set_inputs(plan, set_op)?
            }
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
            SetOperationKind::Intersect | SetOperationKind::Except if all_singleton => (
                vec![singleton_requirement(); inputs.len()].into_boxed_slice(),
                Distribution::Singleton,
            ),
            SetOperationKind::Intersect | SetOperationKind::Except => {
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
            || aggregate.is_merge.len() != aggregate.aggregates.len()
        {
            return Err(ContractLoweringError::InvalidAggregate {
                detail: "group/call/merge arities differ from the output layout",
            });
        }

        let (phases, child) = match aggregate.mode {
            AggMode::Single => {
                if aggregate.is_merge.iter().any(|merge| *merge) {
                    return Err(ContractLoweringError::InvalidAggregate {
                        detail: "single aggregate consumes an intermediate state",
                    });
                }
                let child = self.lower_node(&plan.children[0])?;
                let child = if aggregate.group_by.is_empty() {
                    self.ensure_singleton(child, &plan.children[0].output_columns)?
                } else {
                    child
                };
                (
                    vec![AggregatePhase::Single; aggregate.aggregates.len()],
                    child,
                )
            }
            AggMode::Global => {
                // A node that finishes its groups need not be merging every
                // call: `count(distinct x), sum(y)` splits into one that merges
                // the sum's state while it still reads x's values. Only the
                // merging calls pair with a phase below, so only they take a
                // sequence.
                let sequences = aggregate
                    .is_merge
                    .iter()
                    .filter(|merge| **merge)
                    .map(|_| self.allocate_aggregate_sequence())
                    .collect::<Result<Vec<_>, _>>()?
                    .into_boxed_slice();
                let merges = !sequences.is_empty();
                let previous_sequences =
                    self.pending_aggregate_sequences.replace(sequences.clone());
                let previous_used =
                    std::mem::replace(&mut self.pending_aggregate_sequence_used, false);
                let child_result = self.lower_node(&plan.children[0]);
                let used = self.pending_aggregate_sequence_used;
                self.pending_aggregate_sequences = previous_sequences;
                self.pending_aggregate_sequence_used = previous_used;
                let child = child_result?;
                if merges && !used {
                    return Err(ContractLoweringError::MissingPlannerFact {
                        node: "HashAggregate",
                        fact: "a structurally connected Local producer for every Global call",
                    });
                }
                let child = if aggregate.group_by.is_empty() {
                    self.ensure_singleton(child, &plan.children[0].output_columns)?
                } else {
                    child
                };
                let mut taken = sequences.iter().copied();
                let phases = aggregate
                    .is_merge
                    .iter()
                    .map(|merge| {
                        if *merge {
                            taken
                                .next()
                                .map(|sequence| AggregatePhase::Final { sequence })
                                .ok_or(ContractLoweringError::InvalidAggregate {
                                    detail: "global aggregate has more merging calls than sequences",
                                })
                        } else {
                            Ok(AggregatePhase::Single)
                        }
                    })
                    .collect::<Result<Vec<_>, _>>()?;
                (phases, child)
            }
            AggMode::Local => {
                if aggregate.is_merge.iter().any(|merge| *merge) {
                    return Err(ContractLoweringError::InvalidAggregate {
                        detail: "local aggregate consumes an intermediate state",
                    });
                }
                let sequences = self.pending_aggregate_sequences.clone().ok_or(
                    ContractLoweringError::MissingPlannerFact {
                        node: "HashAggregate",
                        fact: "the exact downstream final sequence for a Local producer",
                    },
                )?;
                if sequences.len() != aggregate.aggregates.len() {
                    return Err(ContractLoweringError::InvalidAggregate {
                        detail: "Local and Global aggregate call arities differ",
                    });
                }
                self.pending_aggregate_sequence_used = true;
                let child = self.lower_node(&plan.children[0])?;
                (
                    sequences
                        .iter()
                        .copied()
                        .map(|sequence| AggregatePhase::Partial { sequence })
                        .collect(),
                    child,
                )
            }
            AggMode::DistinctGlobal | AggMode::DistinctLocal => {
                // A dedup phase, and the per-instance rollup that reads it,
                // stand in the middle of a chain: no call here finishes, so
                // every one either merges the state below it or starts the
                // state above it. The sequences are the ones the finishing
                // node allocated, one per call, and this node keeps its own
                // while handing the merging half further down.
                let sequences = self.pending_aggregate_sequences.clone().ok_or(
                    ContractLoweringError::MissingPlannerFact {
                        node: "HashAggregate",
                        fact: "the exact downstream final sequence for a DISTINCT producer",
                    },
                )?;
                if sequences.len() != aggregate.aggregates.len() {
                    return Err(ContractLoweringError::InvalidAggregate {
                        detail: "DISTINCT and downstream aggregate call arities differ",
                    });
                }
                self.pending_aggregate_sequence_used = true;
                let below = aggregate
                    .is_merge
                    .iter()
                    .zip(sequences.iter().copied())
                    .filter_map(|(merge, sequence)| merge.then_some(sequence))
                    .collect::<Vec<_>>()
                    .into_boxed_slice();
                let merges = !below.is_empty();
                let previous_sequences = self.pending_aggregate_sequences.replace(below);
                let previous_used =
                    std::mem::replace(&mut self.pending_aggregate_sequence_used, false);
                let child_result = self.lower_node(&plan.children[0]);
                let used = self.pending_aggregate_sequence_used;
                self.pending_aggregate_sequences = previous_sequences;
                self.pending_aggregate_sequence_used = previous_used;
                let child = child_result?;
                if merges && !used {
                    return Err(ContractLoweringError::MissingPlannerFact {
                        node: "HashAggregate",
                        fact: "a structurally connected producer for every merging DISTINCT call",
                    });
                }
                // The dedup phase reads a shuffle on its own keys and so
                // finishes them; the rollup above it is per instance. Only
                // the one that finishes its groups needs them gathered when
                // it groups by nothing at all.
                let child =
                    if aggregate.mode == AggMode::DistinctGlobal && aggregate.group_by.is_empty() {
                        self.ensure_singleton(child, &plan.children[0].output_columns)?
                    } else {
                        child
                    };
                let phases = aggregate
                    .is_merge
                    .iter()
                    .zip(sequences.iter().copied())
                    .map(|(merge, sequence)| {
                        if *merge {
                            AggregatePhase::Intermediate { sequence }
                        } else {
                            AggregatePhase::Partial { sequence }
                        }
                    })
                    .collect();
                (phases, child)
            }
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

        // The states this node merges stand at the tail of its child's
        // columns, after that child's own grouping keys, in the order this
        // node's merging calls are written. The count is what pairs them: a
        // child produces exactly one state per merging call above it, which
        // is also what the sequence threading above relies on. This node's
        // other calls read values and have no state below them, so its own
        // call ordinals do not index the child.
        let merging_calls = aggregate.is_merge.iter().filter(|merge| **merge).count();
        let state_base = plan.children[0]
            .output_columns
            .len()
            .checked_sub(merging_calls)
            .ok_or(ContractLoweringError::InvalidAggregate {
                detail: "state-consuming aggregates outnumber the states in their child",
            })?;
        let mut merge_ordinal = 0usize;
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
                arguments = call
                    .source
                    .arguments()
                    .iter()
                    .enumerate()
                    .map(|(ordinal, argument)| {
                        let emitted = if let Some(column) = call.source.projected_argument(ordinal)
                        {
                            self.lower_projected_aggregate_input(node, column, &child.columns)?
                                .0
                        } else {
                            self.lower_captured_aggregate_argument(
                                node,
                                argument,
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
                        )
                    })
                    .collect::<Result<Vec<_>, _>>()?;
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
                // A state-consuming phase reads what the phase before it
                // produced, not the arguments that phase was given: the
                // state standing at this aggregate's own ordinal among the
                // child's aggregate outputs. Ordering was settled while the
                // values were still there, so a phase that only merges
                // states cannot carry one. DISTINCT it may still be written
                // with -- the planner keeps the flag on every phase of a
                // `count(distinct x)` because it is how the call is named --
                // and the phase simply does not apply it again.
                // The retained logical request may include original ORDER
                // channels. This physical phase consumes only their state.
                let state_column = plan.children[0]
                    .output_columns
                    .get(state_base + merge_ordinal)
                    .ok_or(ContractLoweringError::InvalidAggregate {
                        detail: "state-consuming aggregate has no state input in its child",
                    })?;
                merge_ordinal += 1;
                let state = child.columns.get(&state_column.column_id).copied().ok_or(
                    ContractLoweringError::UnknownColumnReference(state_column.column_id),
                )?;
                state_input = Some(AggregateStateEndpoint {
                    fragment: child.fragment,
                    node: child.node,
                    value: state,
                });
                let state_type = self.value_declared_type(state)?;
                // The state must be the one this very aggregate produces, so
                // an ordinal that lines up against the wrong column is caught
                // here rather than reaching the backend as a merge of another
                // aggregate's state.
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
            // Retain the original source/layout refusal before a fresh selection
            // can change actual root nullability. Merge phases still follow their
            // existing path until their actual producer request can be loaned.
            let canonical = match (channels, logical_source.captured()) {
                (Some(channels), Some(captured)) => {
                    Some(self.author_canonical_update_aggregate(node, captured, &channels)?)
                }
                _ => None,
            };
            let binding = match &canonical {
                Some(canonical) => lower_aggregate_binding_from_selection(
                    call,
                    canonical.selected(),
                    phase,
                    &mut self.work,
                )?,
                None => original_binding,
            };
            let expected_output_type = binding
                .output_type()
                .ok_or(ContractLoweringError::InvalidAggregate {
                    detail: "state-producing aggregate has no state contract",
                })?
                .clone();
            if canonical.is_some() {
                let published = published_value_type(&original_output_type, &expected_output_type);
                self.work.flush()?;
                if !expected_output_type
                    .exactly_equals_observed::<ContractLoweringError>(&published, || {
                        self.work.step().map_err(ContractLoweringError::from)
                    })?
                {
                    return Err(ContractLoweringError::InvalidAggregate {
                        detail: "canonical aggregate update changes original logical or nested type facts",
                    });
                }
                self.work.step()?;
                self.work.flush()?;
            }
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
        let child = self.lower_node(&plan.children[0])?;
        let node = self.fragment_mut().reserve_node_id()?;
        let mut expressions = Vec::with_capacity(items.len());
        let mut output = Vec::with_capacity(items.len());
        let mut columns = BTreeMap::new();

        for (ordinal, (item, column)) in items.iter().zip(&plan.output_columns).enumerate() {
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
                    let ty = published_value_type(
                        &value_type(column),
                        &self.expression_value_type(node, expression)?,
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

    fn lower_unpivot(
        &mut self,
        plan: &PhysicalPlanNode,
        unpivot: &crate::planner::payload::PlanUnpivotNode,
    ) -> Result<LoweredNode, ContractLoweringError> {
        expect_children(plan, 1)?;
        require_output_shape("Unpivot", &plan.output_columns, &unpivot.output_columns)?;
        unpivot
            .validate_against(
                &plan.children[0].output_columns,
                self.constant_policy,
                self.control,
            )
            .map_err(|error| match error {
                crate::compiler::SqlCompileError::Cancelled => {
                    ContractLoweringError::Control(CompileControlError::Cancelled)
                }
                crate::compiler::SqlCompileError::DeadlineExceeded => {
                    ContractLoweringError::Control(CompileControlError::DeadlineExceeded)
                }
                crate::compiler::SqlCompileError::ResourceExhausted => {
                    ContractLoweringError::Control(CompileControlError::ResourceExhausted)
                }
                error => ContractLoweringError::InvalidUnpivot {
                    detail: error.to_string(),
                },
            })?;

        let child = self.lower_node(&plan.children[0])?;
        let node = self.fragment_mut().reserve_node_id()?;
        let mut output = Vec::with_capacity(plan.output_columns.len());
        let mut columns = BTreeMap::new();
        for (ordinal, column) in plan.output_columns.iter().enumerate() {
            let value = self.fragment_mut().add_value(
                value_type(column),
                ValueOrigin::NodeOutput {
                    node,
                    output_ordinal: checked_ordinal("Unpivot output", ordinal)?,
                },
            )?;
            insert_output_column("Unpivot", ordinal, column, value, &mut columns)?;
            output.push(value);
        }

        let passthrough = unpivot
            .passthrough_columns
            .iter()
            .map(|mapping| {
                Ok((
                    child.columns.get(&mapping.input_column_id).copied().ok_or(
                        ContractLoweringError::UnknownColumnReference(mapping.input_column_id),
                    )?,
                    columns.get(&mapping.output_column_id).copied().ok_or(
                        ContractLoweringError::UnknownColumnReference(mapping.output_column_id),
                    )?,
                ))
            })
            .collect::<Result<Vec<_>, ContractLoweringError>>()?;
        let value_output = columns
            .get(&unpivot.value_output_column_id)
            .copied()
            .ok_or(ContractLoweringError::UnknownColumnReference(
                unpivot.value_output_column_id,
            ))?;
        let literal_outputs = unpivot
            .literal_output_column_ids
            .iter()
            .map(|column| {
                columns
                    .get(column)
                    .copied()
                    .ok_or(ContractLoweringError::UnknownColumnReference(*column))
            })
            .collect::<Result<Vec<_>, _>>()?;
        let mut mappings = Vec::with_capacity(unpivot.value_mappings.len());
        for mapping in &unpivot.value_mappings {
            let input = child
                .columns
                .get(&mapping.input_value_column_id)
                .copied()
                .ok_or(ContractLoweringError::UnknownColumnReference(
                    mapping.input_value_column_id,
                ))?;
            let mut constants = Vec::with_capacity(mapping.constants.len());
            for constant in &mapping.constants {
                constants.push(match constant {
                    crate::analysis::UnpivotConstant::Scalar(expression) => {
                        let definition =
                            self.lower_expression(node, expression, &BTreeMap::new())?;
                        ContractUnpivotConstant::Scalar(self.root_definition(
                            node,
                            definition,
                            EvaluationDemand::Value,
                            RootScope::Port(0),
                        )?)
                    }
                    crate::analysis::UnpivotConstant::Int32List(_)
                    | crate::analysis::UnpivotConstant::Utf8Map(_) => {
                        self.author_unpivot_collection(constant)?
                    }
                });
            }
            mappings.push(UnpivotValueMapping {
                input,
                constants: constants.into_boxed_slice(),
            });
        }
        let max_output_rows = u64::try_from(unpivot.max_output_rows).map_err(|_| {
            ContractLoweringError::InvalidUnpivot {
                detail: "max_output_rows exceeds u64".to_string(),
            }
        })?;
        let max_output_bytes = u64::try_from(unpivot.max_output_bytes).map_err(|_| {
            ContractLoweringError::InvalidUnpivot {
                detail: "max_output_bytes exceeds u64".to_string(),
            }
        })?;
        let passthrough_map = passthrough.iter().copied().collect::<BTreeMap<_, _>>();
        self.fragment_mut().add_row_rewriting(
            node,
            child.node,
            Some(&passthrough_map),
            output.clone().into_boxed_slice(),
            NodeKind::Unpivot {
                spec: UnpivotSpec {
                    passthrough: passthrough.into_boxed_slice(),
                    value_output,
                    literal_outputs: literal_outputs.into_boxed_slice(),
                    mappings: mappings.into_boxed_slice(),
                    max_output_rows,
                    max_output_bytes,
                },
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
                self.append_limit_gather(source, &child_plan.output_columns, limit, offset)?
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
            self.append_limit_gather(child, &plan.output_columns, limit, offset)?
        };
        self.append_limit(child, limit, offset, phase)
    }

    fn append_limit_gather(
        &mut self,
        mut source: LoweredNode,
        output_columns: &[OutputColumn],
        limit: Option<u64>,
        offset: u64,
    ) -> Result<(LoweredNode, LimitPhase), ContractLoweringError> {
        let bound = limit
            .filter(|limit| *limit > 0)
            .and_then(|limit| limit.checked_add(offset));
        let phase = if let Some(bound) = bound
            && source.properties.row_multiplicity == RowMultiplicity::SingleCopy
            && source.properties.ordering.is_empty()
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
        let child = self.lower_node(&plan.children[0])?;
        // A sort that partitions runs where the rows already are -- the
        // planner shuffled them by the partition keys -- while a global sort
        // needs the one stream it orders.
        let child = if partitioned {
            child
        } else {
            self.ensure_singleton(child, &plan.output_columns)?
        };
        // A sort placed before a window sorts by its partition keys and then
        // by the window's own order, and states the partition keys again
        // beside them. The plan says the two parts once each, so the leading
        // items are checked against the partition keys and then dropped rather
        // than repeated -- a sort whose items do not begin with them is not
        // the shape this node is documented to be.
        let within_partition =
            &sort.items[sort.analytic_partition_by.len().min(sort.items.len())..];
        let node = self.fragment_mut().reserve_node_id()?;
        if partitioned {
            let leading = &sort.items[..sort.analytic_partition_by.len().min(sort.items.len())];
            let invalid_prefix = || ContractLoweringError::UnsupportedSortMode {
                detail: "an analytic sort's leading keys are not its partition keys",
            };
            if leading.len() != sort.analytic_partition_by.len() {
                return Err(invalid_prefix());
            }
            for (item, key) in leading.iter().zip(&sort.analytic_partition_by) {
                if !item.asc || !item.nulls_first {
                    return Err(invalid_prefix());
                }
                let same = match (identity_column_ref(&item.expr), identity_column_ref(key)) {
                    (Some(left), Some(right)) => left == right,
                    // Computed partition keys are gathered by the optimizer.
                    // They still appear in both the ordering prefix and the
                    // partition declaration, just without a column identity.
                    _ => crate::analysis::expr_identity::typed_expr_semantically_eq(
                        &item.expr,
                        key,
                        self.control,
                    )
                    .map_err(|error| match error {
                        crate::compiler::SqlCompileError::Cancelled => {
                            ContractLoweringError::Control(CompileControlError::Cancelled)
                        }
                        crate::compiler::SqlCompileError::DeadlineExceeded => {
                            ContractLoweringError::Control(CompileControlError::DeadlineExceeded)
                        }
                        crate::compiler::SqlCompileError::ResourceExhausted => {
                            ContractLoweringError::Control(CompileControlError::ResourceExhausted)
                        }
                        _ => invalid_prefix(),
                    })?,
                };
                if !same {
                    return Err(invalid_prefix());
                }
            }
        }
        let LoweredOrdering {
            expressions: order_by,
            ..
        } = self.lower_ordering(node, within_partition, &child.columns)?;
        // A partition key states no direction in the statement and none on the
        // wire; the executor groups partitions ascending with nulls first, so
        // that is what the plan says the rows come out in.
        let partition_by = sort
            .analytic_partition_by
            .iter()
            .map(|expression| {
                let definition = self.lower_expression(node, expression, &child.columns)?;
                Ok(SortExpr {
                    expr: self.root_definition(
                        node,
                        definition,
                        EvaluationDemand::Value,
                        RootScope::Port(0),
                    )?,
                    direction: SortDirection::Ascending,
                    null_ordering: NullOrdering::First,
                })
            })
            .collect::<Result<Vec<_>, ContractLoweringError>>()?
            .into_boxed_slice();
        let mode = match (partitioned, sort.partition_limit) {
            (false, _) => SortMode::Global,
            (true, None) => SortMode::Analytic { partition_by },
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
        if offset == 0 {
            Ok(sorted)
        } else {
            self.append_limit(sorted, None, offset, LimitPhase::Single)
        }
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
        if topn.phase == SqlTopNPhase::Partial {
            // One half of a split the planner performed itself. Its final half
            // is already lowering above it and left the sequence that pairs
            // them here.
            let sequence =
                self.pending_topn_sequence
                    .ok_or(ContractLoweringError::UnsupportedTopNShape {
                        detail: "partial TopN lacks a final-contract TopN sequence identity",
                    })?;
            let limit = topn
                .limit
                .ok_or(ContractLoweringError::InvalidRowCount {
                    context: "TopN limit",
                    value: -1,
                    detail: "TopN has no finite limit",
                })
                .and_then(|value| non_negative_row_count("TopN limit", value))?;
            if topn.offset.unwrap_or(0) != 0 {
                return Err(ContractLoweringError::UnsupportedTopNShape {
                    detail: "partial TopN carries an offset",
                });
            }
            self.pending_topn_sequence_used = true;
            let child = self.lower_node(&plan.children[0])?;
            return self.append_topn(
                child,
                &topn.items,
                limit,
                0,
                ContractTopNPhase::Partial { sequence },
            );
        }
        let limit = topn
            .limit
            .ok_or(ContractLoweringError::InvalidRowCount {
                context: "TopN limit",
                value: -1,
                detail: "TopN has no finite limit",
            })
            .and_then(|value| non_negative_row_count("TopN limit", value))?;
        let offset = topn
            .offset
            .map(|value| non_negative_row_count("TopN offset", value))
            .transpose()?
            .unwrap_or(0);
        limit
            .checked_add(offset)
            .ok_or(ContractLoweringError::RowCountOverflow { node: "TopN" })?;

        // A final TopN pairs with the partial one the planner placed below it,
        // wherever that is: directly under it when the split was of this TopN
        // itself, and further down when the partial was pushed past an
        // aggregate to prune its groups. The sequence offered here is what
        // pairs them; a TopN nothing takes it from is the only one there is.
        let adjacent_partial = matches!(
            &plan.children[0].kind,
            PhysicalPlanKind::TopN(child) if child.phase == SqlTopNPhase::Partial
        );
        let sequence = self.allocate_topn_sequence()?;
        let destination = self.current_fragment;
        if adjacent_partial {
            // The partial prunes in its own fragment and this final finishes
            // what that fragment gathers.
            self.current_fragment = self.allocate_fragment()?;
        }
        let previous_sequence = self.pending_topn_sequence.replace(sequence);
        let previous_used = std::mem::replace(&mut self.pending_topn_sequence_used, false);
        let child_result = self.lower_node(&plan.children[0]);
        let used = self.pending_topn_sequence_used;
        self.pending_topn_sequence = previous_sequence;
        self.pending_topn_sequence_used = previous_used;
        self.current_fragment = destination;
        let child = child_result?;
        if !used {
            let child = self.ensure_singleton(child, &plan.output_columns)?;
            return self.append_topn(child, &topn.items, limit, offset, ContractTopNPhase::Single);
        }
        let child = if adjacent_partial {
            self.append_exchange(child, &plan.output_columns, ExchangeLayout::Gather)?
        } else {
            child
        };
        self.append_topn(
            child,
            &topn.items,
            limit,
            offset,
            ContractTopNPhase::Final { sequence },
        )
    }

    fn append_topn(
        &mut self,
        child: LoweredNode,
        items: &[crate::analysis::SortItem],
        limit: u64,
        offset: u64,
        phase: ContractTopNPhase,
    ) -> Result<LoweredNode, ContractLoweringError> {
        let node = self.fragment_mut().reserve_node_id()?;
        let LoweredOrdering {
            expressions: order_by,
            ..
        } = self.lower_ordering(node, items, &child.columns)?;
        if self.requires_grouped_topn(&child, phase)? {
            return self.append_grouped_topn(node, child, order_by, limit, offset, phase);
        }
        if matches!(phase, ContractTopNPhase::Partial { .. }) {
            let mut grouped: BTreeMap<ValueId, Vec<AggregateStateLink>> = BTreeMap::new();
            for (ordinal, value) in child.output.iter().enumerate() {
                let source_endpoint = AggregateStateEndpoint {
                    fragment: child.fragment,
                    node: child.node,
                    value: *value,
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
                let links = grouped.entry(*value).or_default();
                self.work.step()?;
                self.record_state_link(
                    links,
                    AggregateStateEndpoint {
                        fragment: child.fragment,
                        node: child.node,
                        value: *value,
                    },
                    0,
                    ordinal,
                )?;
            }
            for (value, links) in grouped {
                let endpoint = self.state_endpoint(node, value);
                self.call_sources
                    .state_sources
                    .transport_observed(
                        endpoint,
                        AggregateStateTransport::PartialTopN,
                        links,
                        &mut self.work,
                    )
                    .map_err(Self::state_source_error)?;
            }
        }
        self.fragment_mut()
            .add_top_n(node, child.node, order_by, limit, offset, phase)?;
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
                    keys: assertion.group_key_column_ids.clone().into_boxed_slice(),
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
        if repeat.repeat_column_ref_ids.is_empty()
            || repeat.repeat_column_ref_ids.len() != repeat.grouping_ids.len()
        {
            return Err(ContractLoweringError::InvalidRepeat {
                detail: "grouping sets and grouping ids must be non-empty and have equal width"
                    .to_string(),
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
        if repeat.all_rollup_column_ids.len() > u64::BITS as usize {
            return Err(ContractLoweringError::InvalidRepeat {
                detail: "grouping key width exceeds the u64 grouping-id domain".to_string(),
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
        for (set_ordinal, (set, grouping_id)) in repeat
            .repeat_column_ref_ids
            .iter()
            .zip(&repeat.grouping_ids)
            .enumerate()
        {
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
            let mut expected_id = 0_u64;
            for (index, column) in repeat.all_rollup_column_ids.iter().enumerate() {
                if !seen.contains(column) {
                    expected_id |= 1_u64 << (repeat.all_rollup_column_ids.len() - 1 - index);
                }
            }
            if *grouping_id != expected_id {
                return Err(ContractLoweringError::InvalidRepeat {
                    detail: format!(
                        "grouping set {set_ordinal} bitmap {grouping_id} differs from exact bitmap {expected_id}"
                    ),
                });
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
        // The keys are the domain every set is read against, in the order the
        // planner writes their presence into a grouping id.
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
        if result_types.len() != table_function.output_columns.len() {
            return Err(ContractLoweringError::ArityMismatch {
                context: "TableFunction relation result",
                expected: result_types.len(),
                actual: table_function.output_columns.len(),
            });
        }
        let expected_plan_outputs = child
            .output
            .len()
            .checked_add(result_types.len())
            .ok_or_else(|| ContractLoweringError::InvalidTableFunction {
                detail: "output arity overflowed".to_string(),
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
        let canonical =
            self.author_canonical_call_selection(node, &captured, None, &arguments, &channels)?;
        let selected = canonical.selected();
        let novarocks_functions::FunctionResultType::Relation(result_types) = &selected.result_type
        else {
            return Err(ContractLoweringError::InvalidTableFunction {
                detail: "canonical table owner selected a scalar result".into(),
            });
        };
        if selected.aggregate.is_some() || result_types.len() != table_function.output_columns.len()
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
        let mut current = self.lower_node(&plan.children[0])?;

        let mut current_output_columns = plan.children[0].output_columns.clone();
        let mut start = 0;
        while start < window.window_exprs.len() {
            let first = &window.window_exprs[start];
            let mut end = start + 1;
            while end < window.window_exprs.len()
                && same_window_signature(&window.window_exprs[end], first)
            {
                end += 1;
            }
            current = self.lower_window_group(
                current,
                &current_output_columns,
                &window.window_exprs[start..end],
                &window_columns[start..end],
                start == 0,
            )?;
            current_output_columns.extend_from_slice(&window_columns[start..end]);
            start = end;
        }
        // What stands above reads the columns the statement published, in the
        // order it published them.
        let visible = plan
            .output_columns
            .iter()
            .map(|column| {
                current.columns.get(&column.column_id).copied().ok_or(
                    ContractLoweringError::UnknownColumnReference(column.column_id),
                )
            })
            .collect::<Result<Vec<_>, _>>()?;
        current.output = visible.into_boxed_slice();
        current.display_names = plan
            .output_columns
            .iter()
            .map(|column| column.name.clone())
            .collect::<Vec<_>>()
            .into_boxed_slice();
        Ok(current)
    }

    fn lower_window_group(
        &mut self,
        mut child: LoweredNode,
        child_output_columns: &[OutputColumn],
        expressions: &[crate::planner::payload::WindowExpr],
        output_columns: &[OutputColumn],
        first_group: bool,
    ) -> Result<LoweredNode, ContractLoweringError> {
        let first = expressions
            .first()
            .ok_or_else(|| ContractLoweringError::InvalidWindow {
                detail: "window group is empty".to_string(),
            })?;
        if first.partition_by.is_empty() {
            child = self.ensure_singleton(child, child_output_columns)?;
        } else if !distribution_colocates_columns(
            &child.properties.distribution,
            &first.partition_by,
            &child.columns,
        )? {
            return Err(ContractLoweringError::PropertyRequirementUnsatisfied {
                node: "Window",
                detail: "input distribution does not colocate the exact partition keys",
            });
        }

        let needs_sort = match window_ordering_keys(first, &child.columns)? {
            Some(expected_ordering) => {
                if expected_ordering.is_empty() {
                    false
                } else {
                    !ordering_has_prefix(&child.properties.ordering, &expected_ordering)
                }
            }
            // The logical builder places the first group's expression sort
            // below the Window. Its ordering cannot be named as a ValueId,
            // so a later group must sort again for its own distinct keys.
            None => !first_group,
        };
        if needs_sort {
            child = self.append_analytic_sort(child, first)?;
        }

        let node = self.fragment_mut().reserve_node_id()?;
        let partition_by =
            lower_window_partition_expressions(self, node, &first.partition_by, &child.columns)?;
        let order_by = self
            .lower_ordering(node, &first.order_by, &child.columns)?
            .expressions;
        let mut output = child.output.to_vec();
        let mut columns = child.columns.clone();
        let mut window_calls = Vec::with_capacity(expressions.len());
        for (index, (expression, output_column)) in
            expressions.iter().zip(output_columns).enumerate()
        {
            if !same_window_signature(expression, first)
                || expression.output_column_id != output_column.column_id
                || expression.result_type != *output_column.value_type.data_type()
            {
                return Err(ContractLoweringError::OutputColumnMismatch {
                    node: "Window",
                    ordinal: child.output.len() + index,
                    detail: "window group signature or output identity differs".to_string(),
                });
            }
            let original_type = window_result_type(&expression.binding)?;
            if original_type != value_type(output_column) {
                return Err(ContractLoweringError::OutputColumnMismatch {
                    node: "Window",
                    ordinal: child.output.len() + index,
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
                    ordinal: child.output.len() + index,
                    detail: "window output type differs from its exact function binding"
                        .to_string(),
                });
            }
            let value = self.fragment_mut().add_value(
                expression_type,
                ValueOrigin::NodeOutput {
                    node,
                    output_ordinal: checked_ordinal("Window output", child.output.len() + index)?,
                },
            )?;
            insert_output_column(
                "Window",
                child.output.len() + index,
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
        self.fragment_mut().add_row_widening(
            node,
            child.node,
            output.clone().into_boxed_slice(),
            NodeKind::Window(WindowSpec {
                partition_by,
                order_by,
                calls: window_calls.into_boxed_slice(),
            }),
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

    fn append_analytic_sort(
        &mut self,
        child: LoweredNode,
        window: &crate::planner::payload::WindowExpr,
    ) -> Result<LoweredNode, ContractLoweringError> {
        let node = self.fragment_mut().reserve_node_id()?;
        let partition_by =
            lower_window_partition_expressions(self, node, &window.partition_by, &child.columns)?;
        let order_by = self
            .lower_ordering(node, &window.order_by, &child.columns)?
            .expressions;
        let mode = if partition_by.is_empty() {
            SortMode::Global
        } else {
            SortMode::Analytic { partition_by }
        };
        self.fragment_mut()
            .add_sort(node, child.node, order_by, mode)?;
        let properties = self
            .fragment_mut()
            .node_output_properties(node)
            .expect("the sort was just inserted")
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
        for definition in args.iter().copied() {
            arguments.push(self.root_definition(
                owner,
                definition,
                EvaluationDemand::Value,
                RootScope::Port(0),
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
        let canonical = self.author_canonical_call_selection(
            owner,
            &captured,
            Some(SqlExpressionCallKind::Window),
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
            .map(|frame| self.lower_window_frame(frame))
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
                lifecycle: if aggregate_source.is_some() {
                    novarocks_functions::PureCallLifecycle::AggregateWindow {
                        distinct: window.distinct,
                        ordered: !window.function_order_by.is_empty(),
                    }
                } else {
                    novarocks_functions::PureCallLifecycle::Window
                },
                captured,
                canonical_operational: canonical,
                arguments: source_arguments,
                channels,
            },
        })
    }

    fn lower_window_frame(
        &mut self,
        frame: &crate::analysis::WindowFrame,
    ) -> Result<ContractWindowFrame, ContractLoweringError> {
        let units = match frame.frame_type {
            crate::analysis::WindowFrameType::Rows => WindowFrameUnits::Rows,
            crate::analysis::WindowFrameType::Range => WindowFrameUnits::Range,
        };
        if units == WindowFrameUnits::Range
            && (matches!(
                frame.start,
                crate::analysis::WindowBound::Preceding(_)
                    | crate::analysis::WindowBound::Following(_)
            ) || matches!(
                frame.end,
                crate::analysis::WindowBound::Preceding(_)
                    | crate::analysis::WindowBound::Following(_)
            ))
        {
            return Err(ContractLoweringError::InvalidWindow {
                detail: "RANGE offsets require typed order-key arithmetic unavailable in contract revision 1"
                    .to_string(),
            });
        }
        Ok(ContractWindowFrame {
            units,
            start: self.lower_window_bound(&frame.start)?,
            end: self.lower_window_bound(&frame.end)?,
            exclusion: WindowFrameExclusion::NoOthers,
        })
    }

    fn lower_window_bound(
        &mut self,
        bound: &crate::analysis::WindowBound,
    ) -> Result<ContractWindowBound, ContractLoweringError> {
        let offset = |visitor: &mut Self, value: i64| {
            if value < 0 {
                return Err(ContractLoweringError::InvalidWindow {
                    detail: "window frame offset is negative".to_string(),
                });
            }
            if value == 0 {
                return Ok(None);
            }
            // A frame offset is a non-negative count, already checked above.
            // It is stated as Int64 because that is what the contract's own
            // window bound reads and what the wire carries; an unsigned
            // literal would say the same number in a type neither accepts.
            let ty = ValueType::new(DataType::Int64, false);
            visitor.work.flush()?;
            let constant = crate::constant::admit_syntax_constant(
                &LiteralValue::Int(value),
                &ty,
                visitor.constant_policy,
                visitor.control,
            )?;
            visitor.work.flush()?;
            visitor.register_constant_source(&constant, &ty).map(Some)
        };
        Ok(match bound {
            crate::analysis::WindowBound::UnboundedPreceding => {
                ContractWindowBound::UnboundedPreceding
            }
            crate::analysis::WindowBound::Preceding(value) => match offset(self, *value)? {
                Some(expression) => ContractWindowBound::Preceding(expression),
                None => ContractWindowBound::CurrentRow,
            },
            crate::analysis::WindowBound::CurrentRow => ContractWindowBound::CurrentRow,
            crate::analysis::WindowBound::Following(value) => match offset(self, *value)? {
                Some(expression) => ContractWindowBound::Following(expression),
                None => ContractWindowBound::CurrentRow,
            },
            crate::analysis::WindowBound::UnboundedFollowing => {
                ContractWindowBound::UnboundedFollowing
            }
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
        arguments: &[ExprId],
        channels: &[LoweredOperationalChannel],
    ) -> Result<Arc<CanonicalCallOperationalRequest>, ContractLoweringError> {
        self.scalar_emission(owner)
            .author_canonical_call_selection(captured, kind, arguments, channels)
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

    fn author_unpivot_collection(
        &mut self,
        constant: &crate::analysis::UnpivotConstant,
    ) -> Result<ContractUnpivotConstant, ContractLoweringError> {
        // This is the actual SQL literal source type, not the joined output
        // type. Its non-NULL row can feed an output widened by scalar NULLs.
        self.work.flush()?;
        let ty = ValueType::new(constant.data_type(), constant.nullable());
        let field = std::sync::Arc::new(ty.try_to_field("unpivot_literal")?);
        self.work.flush()?;
        let value = match constant {
            crate::analysis::UnpivotConstant::Int32List(values) => {
                novarocks_constant_types::ConstantValue::from_int32_list(
                    field,
                    ty.clone(),
                    values,
                    self.constant_policy,
                    CompilePhase::Validate,
                    self.control,
                )?
            }
            crate::analysis::UnpivotConstant::Utf8Map(entries) => {
                novarocks_constant_types::ConstantValue::from_utf8_map(
                    field,
                    ty.clone(),
                    entries,
                    self.constant_policy,
                    CompilePhase::Validate,
                    self.control,
                )?
            }
            crate::analysis::UnpivotConstant::Scalar(_) => {
                return Err(ContractLoweringError::InvalidLiteral {
                    kind: "Unpivot collection",
                    detail: "scalar source requires expression lowering".into(),
                });
            }
        };
        self.work.flush()?;
        let reference = self.register_constant_source(&value, &ty)?;
        Ok(match constant {
            crate::analysis::UnpivotConstant::Int32List(_) => {
                ContractUnpivotConstant::Int32List(reference)
            }
            crate::analysis::UnpivotConstant::Utf8Map(_) => {
                ContractUnpivotConstant::Utf8Map(reference)
            }
            crate::analysis::UnpivotConstant::Scalar(_) => {
                unreachable!("scalar source rejected before pool registration")
            }
        })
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
    definitions: usize,
    events: Vec<NullableEmission>,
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
    require_output_shape("Redistribute", &plan.output_columns, &input.output_columns)?;
    Ok(input)
}

fn exchange_partitioning(
    layout: ExchangeLayout,
    source_columns: &BTreeMap<ColumnId, ValueId>,
    destination_columns: &BTreeMap<ColumnId, ValueId>,
) -> Result<EdgePartitioning, ContractLoweringError> {
    let (source_distribution, destination_distribution, destination_multiplicity) = match layout {
        ExchangeLayout::Gather => (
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
            kind: "result label",
            detail: error.to_string(),
        },
    }
}

fn singleton_properties() -> PhysicalProperties {
    PhysicalProperties {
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

fn lower_join_kind(kind: crate::common::JoinKind) -> ContractJoinKind {
    match kind {
        crate::common::JoinKind::LeftMark { .. } => ContractJoinKind::LeftMark,
        crate::common::JoinKind::Cross => ContractJoinKind::Cross,
        crate::common::JoinKind::Inner => ContractJoinKind::Inner,
        crate::common::JoinKind::LeftOuter => ContractJoinKind::LeftOuter,
        crate::common::JoinKind::RightOuter => ContractJoinKind::RightOuter,
        crate::common::JoinKind::FullOuter => ContractJoinKind::FullOuter,
        crate::common::JoinKind::LeftSemi => ContractJoinKind::LeftSemi,
        crate::common::JoinKind::RightSemi => ContractJoinKind::RightSemi,
        crate::common::JoinKind::LeftAnti => ContractJoinKind::LeftAnti,
        crate::common::JoinKind::RightAnti => ContractJoinKind::RightAnti,
        crate::common::JoinKind::NullAwareLeftAnti => ContractJoinKind::NullAwareLeftAnti,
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
        distribution: input.properties.distribution.clone(),
        row_multiplicity: multiplicity,
        ordering: Box::default(),
    };

    match distribution {
        ContractJoinDistribution::BroadcastBuild => {
            // An exchange establishes replication. Deterministic projects
            // and filters can preserve it above that exchange, so the join
            // consumes the exact lowered properties rather than its spelling.
            let safe = match kind {
                ContractJoinKind::Inner => true,
                ContractJoinKind::LeftOuter
                | ContractJoinKind::LeftSemi
                | ContractJoinKind::LeftAnti
                | ContractJoinKind::NullAwareLeftAnti
                | ContractJoinKind::LeftMark => build_side == ContractJoinSide::Right,
                ContractJoinKind::RightOuter
                | ContractJoinKind::RightSemi
                | ContractJoinKind::RightAnti => build_side == ContractJoinSide::Left,
                ContractJoinKind::FullOuter | ContractJoinKind::Cross => false,
            };
            if !safe {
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

/// The partition keys a window groups by, in the order it groups them.
///
/// A key may be an expression -- the merged column a FULL OUTER `USING`
/// produces is the `COALESCE` of its two sides -- and the window evaluates it
/// over the rows it receives. What such a key cannot do is prove a layout
/// colocates it, which is decided where the node's properties are.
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

fn same_window_signature(
    left: &crate::planner::payload::WindowExpr,
    right: &crate::planner::payload::WindowExpr,
) -> bool {
    left.partition_by.len() == right.partition_by.len()
        && left
            .partition_by
            .iter()
            .zip(&right.partition_by)
            .all(|(left, right)| {
                identity_column_ref(left) == identity_column_ref(right)
                    && expression_type(left) == expression_type(right)
            })
        && left.order_by.len() == right.order_by.len()
        && left
            .order_by
            .iter()
            .zip(&right.order_by)
            .all(|(left, right)| {
                identity_column_ref(&left.expr) == identity_column_ref(&right.expr)
                    && expression_type(&left.expr) == expression_type(&right.expr)
                    && left.asc == right.asc
                    && left.nulls_first == right.nulls_first
            })
}

/// The ordering a window requires of its input, when it can be stated.
///
/// An ordering property names values. A window written over an expression --
/// a FULL OUTER `USING` column is the `COALESCE` of its two sides -- requires
/// an ordering the plan has no value to name, and `None` says exactly that:
/// the sort the planner placed below is carried as it wrote it, and nothing
/// above it claims an ordering it cannot prove.
fn window_ordering_keys(
    window: &crate::planner::payload::WindowExpr,
    visible: &BTreeMap<ColumnId, ValueId>,
) -> Result<Option<Vec<OrderingKey>>, ContractLoweringError> {
    let mut ordering = Vec::with_capacity(window.partition_by.len() + window.order_by.len());
    for expression in &window.partition_by {
        let Some(column) = identity_column_ref(expression) else {
            return Ok(None);
        };
        ordering.push(OrderingKey {
            value: visible
                .get(&column)
                .copied()
                .ok_or(ContractLoweringError::UnknownColumnReference(column))?,
            direction: SortDirection::Ascending,
            null_ordering: NullOrdering::First,
        });
    }
    for item in &window.order_by {
        let Some(column) = identity_column_ref(&item.expr) else {
            return Ok(None);
        };
        ordering.push(OrderingKey {
            value: visible
                .get(&column)
                .copied()
                .ok_or(ContractLoweringError::UnknownColumnReference(column))?,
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
        });
    }
    Ok(Some(ordering))
}

fn ordering_has_prefix(actual: &[OrderingKey], required: &[OrderingKey]) -> bool {
    actual.len() >= required.len() && actual[..required.len()] == *required
}

fn distribution_colocates_columns(
    distribution: &Distribution,
    partition_by: &[TypedExpr],
    visible: &BTreeMap<ColumnId, ValueId>,
) -> Result<bool, ContractLoweringError> {
    // One stream holds every partition whole, so there is nothing to compare
    // the keys against -- which is also the only case where a key written as
    // an expression can be colocated at all, since the plan has no value to
    // name it by.
    if *distribution == Distribution::Singleton {
        return Ok(true);
    }
    let mut keys = std::collections::BTreeSet::new();
    for expression in partition_by {
        let Some(column) = identity_column_ref(expression) else {
            return Ok(false);
        };
        keys.insert(
            visible
                .get(&column)
                .copied()
                .ok_or(ContractLoweringError::UnknownColumnReference(column))?,
        );
    }
    Ok(match distribution {
        Distribution::Singleton => true,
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
    })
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
    match &expression.kind {
        ExprKind::ColumnRef { .. }
        | ExprKind::Literal(_)
        | ExprKind::Constant(_)
        | ExprKind::LocalValue(_)
        | ExprKind::LambdaParamRef { .. } => true,
        ExprKind::BooleanConnective { left, right, .. }
        | ExprKind::Let {
            initializer: left,
            body: right,
            ..
        } => {
            expression_is_replica_deterministic(left) && expression_is_replica_deterministic(right)
        }
        ExprKind::Cast { expr, .. } | ExprKind::IsNull { expr, .. } | ExprKind::Nested(expr) => {
            expression_is_replica_deterministic(expr)
        }
        ExprKind::FunctionCall { args, binding, .. } => {
            binding.semantics.volatility == novarocks_physical_plan::FunctionVolatility::Immutable
                && args.iter().all(expression_is_replica_deterministic)
        }
        ExprKind::Case {
            operand,
            when_then,
            else_expr,
            ..
        } => {
            operand
                .as_deref()
                .is_none_or(expression_is_replica_deterministic)
                && when_then.iter().all(|(when, then)| {
                    expression_is_replica_deterministic(when)
                        && expression_is_replica_deterministic(then)
                })
                && else_expr
                    .as_deref()
                    .is_none_or(expression_is_replica_deterministic)
        }
        ExprKind::LambdaFunction { body, .. } | ExprKind::Lambda { body, .. } => {
            expression_is_replica_deterministic(body)
        }
        ExprKind::AggregateCall { .. }
        | ExprKind::WindowCall { .. }
        | ExprKind::SubqueryPlaceholder { .. } => false,
    }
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

fn identity_column_ref(expression: &TypedExpr) -> Option<ColumnId> {
    match &expression.kind {
        ExprKind::ColumnRef { column_id, .. } => Some(*column_id),
        ExprKind::Nested(inner) if expression_type(inner) == expression_type(expression) => {
            identity_column_ref(inner)
        }
        _ => None,
    }
}

fn lower_row_count_assertion(
    assertion: crate::planner::payload::PlanRowCountAssertion,
) -> RowCountAssertion {
    match assertion {
        crate::planner::payload::PlanRowCountAssertion::Eq => RowCountAssertion::Eq,
        crate::planner::payload::PlanRowCountAssertion::Ne => RowCountAssertion::Ne,
        crate::planner::payload::PlanRowCountAssertion::Lt => RowCountAssertion::Lt,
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
                let stated = if let Some(condition) = join
                    .condition
                    .keys()
                    .get(intent.expr_order)
                    .filter(|condition| {
                        condition.facts.runtime_filter_eligible
                            && identity_column_ref(&condition.left).is_some()
                            && identity_column_ref(&condition.right).is_some()
                    }) {
                    let left = &condition.left.value_type;
                    let right = &condition.right.value_type;
                    if left.exactly_equals_observed::<ContractLoweringError>(right, || {
                        work.step().map_err(ContractLoweringError::from)
                    })? {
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
            && !built.exactly_equals_observed::<ContractLoweringError>(&probe_type, || {
                work.step().map_err(ContractLoweringError::from)
            })?
        {
            unstatable.insert(filter_id);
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

/// One display name, cut to what an annotation carries.
///
/// A display name is what EXPLAIN calls a column, and SQL puts no bound on
/// it: a generated name spells out the expression that produced it, which a
/// long literal makes arbitrarily long. The name a reader wants is at the
/// front, so the rest is elided rather than refused -- the result set takes
/// its own column names from the output layout and is unaffected.
fn bounded_display_name(name: &str) -> Box<str> {
    const ELISION: &str = "...";
    let budget = novarocks_physical_plan::MAX_ANNOTATION_VALUE_BYTES;
    if name.len() <= budget {
        return name.into();
    }
    let mut kept = budget - ELISION.len();
    while kept > 0 && !name.is_char_boundary(kept) {
        kept -= 1;
    }
    format!("{}{ELISION}", &name[..kept]).into_boxed_str()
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
        | Unpivot(_)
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
        PhysicalPlanKind::Unpivot(_) => "Unpivot",
        PhysicalPlanKind::Sort(_) => "Sort",
        PhysicalPlanKind::Limit(_) => "Limit",
        PhysicalPlanKind::Values(_) => "Values",
        PhysicalPlanKind::SystemTable(_) => "SystemTable",
        PhysicalPlanKind::Repeat(_) => "Repeat",
        PhysicalPlanKind::Window(_) => "Window",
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
    InvalidUnpivot {
        detail: String,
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
            Self::InvalidUnpivot { detail } => write!(formatter, "invalid Unpivot: {detail}"),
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
