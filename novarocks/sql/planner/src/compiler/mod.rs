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

//! The statement-scoped SQL compiler boundary.
//!
//! This module deliberately owns only neutral compiler inputs and outputs.
//! Application admission, connector execution preparation, encoding,
//! and query lifecycle orchestration remain outside this boundary.
// Design: ADR-0073 (docs/adr/ADR-0073-sql-compilation-freezes-statistics-after-analysis.md)
// Design: ADR-0040 (docs/adr/ADR-0040-sql-compiler-dependency-inversion.md)

pub use crate::explain::distributed_json::{
    DisplayChild, DisplayChildRole, DisplayFragment, DisplayIndex, DisplayNode, DisplayNodeKind,
    DisplaySource, DisplayTree, DistributedJson, FragmentNumbers, PlanDisplay, PlanDisplayDraft,
};
pub use crate::explain::visibility::PlanNames;
use std::fmt;
use std::sync::Arc;
use std::time::Instant;

use crate::analyze_error::AnalyzeError;
use crate::analyzer::QueryAnalysisPurpose;
pub use crate::analyzer::access_columns::{
    AccessRecord, AccessTarget, CheckContext, CheckSubject, RelationRead,
};
pub use crate::analyzer::references::{FunctionReference, RelationReference, StatementReferences};
pub use crate::explain::ExplainLevel;
pub use crate::optimizer::options::{
    JoinDistributionType, JoinReorderingStrategy, OptimizerWorkerCount, SessionOptimizerSettings,
};
pub use crate::optimizer::{is_known_rule_name, optimizer_rule_names};
mod prepared_description;
pub(crate) use prepared_description::DescriptionAnalysis;
pub use prepared_description::{SqlDescribedColumn, SqlPreparedDescription};
mod prepared_parameters;
pub use prepared_parameters::{PreparedContextNeed, PreparedParameterError, SqlPreparedParameters};
mod required_constant;
pub(crate) mod rule_statistics;
pub use rule_statistics::{
    SqlOptimizerTimeout, SqlRuleRecord, SqlRuleStatistics, SqlRuleStatisticsObserver, SqlRuleTimes,
};
pub(crate) mod relation_arguments;
pub(crate) mod table_changes;
pub use relation_arguments::{RelationArgumentFact, RelationArgumentNeed};
pub use required_constant::{
    PreparedRequiredConstant, RequiredConstantEligibility, RequiredConstantInput,
    RequiredConstantRequest, RequiredConstantTarget, SqlAuthoredScalarUnit,
    prepare_required_constant,
};
#[cfg(novarocks_dev_controls)]
pub use required_constant::{
    SqlStandaloneScalarColumn, SqlStandaloneScalarRequest, author_standalone_scalar_for_test,
};
pub use table_changes::{
    TableChangesFact, TableChangesInvocation, TableChangesNeed, TableChangesSelectors,
};

mod captured_catalog;
mod delete_absorption;
mod dml_catalog;
pub use delete_absorption::DeleteAbsorption;
mod write_assignment;
pub use write_assignment::{SqlInsertPolicy, SqlWriteAssignmentSite, SqlWriteAssignments};
mod logical_explain;
mod mv_identity;
pub use mv_identity::MvIdentity;
mod scalar_presence_catalog;
mod statement_system_relation;
pub use crate::planner::distributed::build::{
    AggregateRuntimeDemand, CheckedSqlResultDeclaration, ResultDeclarationError,
    SqlAuthoredPhysicalPlan, SqlCallDependencyLoan, SqlCallDependencyProvenance,
    SqlCallDependencySite, SqlCanonicalDependencyLoan, SqlExpressionCallKind,
    SqlSourceJournalError,
};
pub use crate::planner::distributed::build::{
    PackageSemanticsError, check_pure_call_definitions_observed,
};
pub use captured_catalog::{
    SqlCapturedCatalog, SqlCapturedCatalogPreparation, SqlViewDefinitionAnalysis,
};
#[cfg(test)]
pub(crate) use completion_driver::{
    compile_authored_aggregate_for_test, complete_with_catalog_for_test,
};
pub use dml_catalog::{
    SqlDmlAnalysisProgress, SqlDmlCatalogPreparation, SqlDmlRelationArgumentAnalysis,
    SqlDmlTableChangesAnalysis,
};
pub use logical_explain::{
    SqlColumnEstimates, SqlEstimateInput, SqlLogicalExplainCatalog, SqlOutputEstimates,
};
pub use mv_rewrite::{
    MvRewriteDefinitionIndex, SqlImvAggregateContractFacts, SqlImvAggregateExecutionFacts,
    SqlImvAggregateExecutionStateColumnFacts, SqlImvAggregateStateColumnFacts,
    SqlImvAggregateStateRoleFacts, SqlImvAggregateVisibleColumnFacts, SqlImvBaseContractFacts,
    SqlImvBaseFieldFacts, SqlImvBaseSnapshotFacts, SqlImvBranchContractFacts, SqlImvContentField,
    SqlImvExpressionFacts, SqlImvExpressionKindFacts, SqlImvJoinContractFacts, SqlImvJoinKindFacts,
    SqlImvJoinPredicateFacts, SqlImvOutputColumnFacts, SqlImvPartitionFacts,
    SqlImvPartitionFieldFacts, SqlImvPartitionTransformFacts, SqlImvQualifiedFieldFacts,
    SqlImvRefreshHistoryFacts, SqlImvRewriteSnapshotBuilder, SqlImvRewriteSnapshotHandle,
    SqlImvSchemaContractFacts, SqlImvTargetColumnsFacts, SqlImvTargetContractFacts,
    SqlImvTargetVisibleColumnFacts, SqlMvContentApplyTarget, SqlMvDefinitionResolutionContext,
    SqlMvRelationOccurrenceId, SqlMvRewriteBaseTableFacts, SqlMvRewriteDefinitionFacts,
    SqlMvRewritePublicationInput, SqlMvRewritePublicationRelation, SqlMvRewriteSelectionFacts,
    SqlMvRewriteSourceOccurrenceFacts,
};
pub(crate) use statement_system_relation::StatementSystemRelationSource;
pub(crate) use statement_system_relation::statement_system_relation_site;

// The request profile has one owner; application test fixtures may author
// their explicit ceiling without a second default or translation vocabulary.
pub use novarocks_functions::ConstantValidation;

/// SQL's read-only observation of statement cancellation.
///
/// The application owns cancellation reasons and sources.  Compiler phases
/// only need this single immutable fact, so the SQL boundary never imports
/// query-lifecycle cancellation state.
pub trait SqlCancellationObservation: Send + Sync {
    fn is_cancelled(&self) -> bool;
}

/// A narrow catalog capability available to one compiler request.
///
/// Concrete connector clients and registry mutation APIs are intentionally not
/// part of this contract. The connector is a query-scoped snapshot and owns the
/// one binding store shared by analysis, statistics, and scan preparation.
pub trait SqlCatalogSnapshot {
    fn planner_table_provider(&self) -> &dyn crate::catalog::PlannerTableProvider;
}

/// Borrowed adapter over the application-owned query-local table snapshot.
///
/// It exposes only the catalog vocabulary required by `SqlAnalyzeRequest` and
/// cannot construct or mutate planner tables itself.
pub struct SqlPlannerTableSnapshot<'a> {
    connector: &'a dyn crate::catalog::PlannerTableProvider,
}

impl<'a> SqlPlannerTableSnapshot<'a> {
    pub fn new(connector: &'a dyn crate::catalog::PlannerTableProvider) -> Self {
        Self { connector }
    }
}

impl SqlCatalogSnapshot for SqlPlannerTableSnapshot<'_> {
    fn planner_table_provider(&self) -> &dyn crate::catalog::PlannerTableProvider {
        self.connector
    }
}

/// Query statistics facts collected during one compilation.  This is a SQL
/// value: it contains no connector, control host, or mutable cache handle.
pub(crate) struct SqlStatisticsPlan {
    pub(crate) snapshot: crate::optimizer::stats_input::QueryStatsSnapshot,
    next_stats_ref: u32,
}

impl SqlStatisticsPlan {
    pub(crate) fn empty() -> Self {
        Self {
            snapshot: crate::optimizer::stats_input::QueryStatsSnapshot::empty(),
            next_stats_ref: 0,
        }
    }

    pub(crate) fn add_stats(
        &mut self,
        label: impl Into<String>,
        stats: crate::optimizer::stats_input::BaseTableStatistics,
    ) -> crate::optimizer::stats_input::StatsRef {
        let stats_ref = crate::optimizer::stats_input::StatsRef::new(self.next_stats_ref);
        self.next_stats_ref += 1;
        self.snapshot.insert(stats_ref, label, stats);
        stats_ref
    }

    #[allow(
        dead_code,
        reason = "The next statistics reference is retained for the pending distributed explain handoff."
    )]
    pub(crate) fn set_next_stats_ref(&mut self, next_stats_ref: u32) {
        self.next_stats_ref = next_stats_ref;
    }
}

/// A narrow, exact statistics capability available to one request.  It reads
/// only bindings captured by the paired catalog snapshot; it cannot ask for a
/// newer connector generation.
pub(crate) trait SqlStatisticsSnapshot {
    fn collect_table_statistics(
        &self,
        database: &str,
        table: &crate::planner::table::TableDef,
    ) -> Result<(String, crate::optimizer::stats_input::BaseTableStatistics), SqlCompileError>;

    fn scan_volume(
        &self,
        _table: &crate::planner::table::TableDef,
    ) -> Option<crate::planning::mv::SqlMvCostScanVolume> {
        None
    }
}

impl SqlStatisticsSnapshot for crate::planning::dml::DmlStatisticsSnapshot {
    fn scan_volume(
        &self,
        table: &crate::planner::table::TableDef,
    ) -> Option<crate::planning::mv::SqlMvCostScanVolume> {
        let crate::planner::table::ScanSource::Sql(source) = &table.source;
        self.0
            .mv_scan_volumes
            .iter()
            .copied()
            .find(|volume| volume.matches(source))
    }

    fn collect_table_statistics(
        &self,
        database: &str,
        table: &crate::planner::table::TableDef,
    ) -> Result<(String, crate::optimizer::stats_input::BaseTableStatistics), SqlCompileError> {
        let crate::planner::table::ScanSource::Sql(source) = &table.source;
        let label = format!(
            "{}.{}.{}",
            source.table.catalog, source.table.namespace, source.table.table
        );
        let _ = database;
        if let Some(volume) = self.scan_volume(table) {
            use crate::optimizer::stats_input::SqlStatisticsFatalError;
            use crate::optimizer::{
                statistics::Confidence,
                stats_input::{BaseTableStatistics, StatValue, StatsSource},
            };
            let columns = match self.0.get(source.binding) {
                // Whole-table column statistics do not describe a signed window.
                Ok(_)
                    if matches!(
                        volume.version,
                        crate::planning::mv::SqlMvCostScanVersion::Delta { .. }
                    ) =>
                {
                    Default::default()
                }
                Ok(entry) => entry.statistics.columns.clone(),
                Err(SqlStatisticsFatalError::BindingMissing) => Default::default(),
                Err(error) => {
                    return Err(SqlCompileError::Compilation(format!(
                        "frozen SQL statistics binding `{label}` is invalid: {error}"
                    )));
                }
            };
            return Ok((
                label,
                BaseTableStatistics {
                    row_count: StatValue::known(
                        volume.rows,
                        if volume.exact_rows {
                            Confidence::Exact
                        } else {
                            Confidence::Estimated
                        },
                        StatsSource::IcebergManifest,
                    ),
                    columns,
                    source: StatsSource::IcebergManifest,
                },
            ));
        }
        if self.0.require_mv_scan_volumes {
            return Err(SqlCompileError::InvalidRequest(format!(
                "MV optimizer cost has no exact scan volume for {label}"
            )));
        }
        self.0
            .get(source.binding)
            .map(|entry| (entry.label.clone(), entry.statistics.clone()))
            .map_err(|error| {
                SqlCompileError::Compilation(format!(
                    "frozen SQL statistics binding `{label}` is invalid: {error}"
                ))
            })
    }
}

/// Required evidence for an incremental-MV rewrite.  This is data frozen by
/// application admission, not a callback that can re-enter application code
/// while the compiler is running.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SqlImvRewriteValidation {
    None,
    Aggregate,
    JoinAggregate,
    BranchUnionAggregate,
}

/// Application-frozen incremental-MV planning input.  The compiler owns the
/// rewrite pipeline and its validation; application provides only the exact
/// immutable refresh facts captured for this statement.
#[derive(Clone)]
pub struct SqlImvPlanningInput {
    snapshot: SqlImvRewriteSnapshotHandle,
    pub(crate) validation: SqlImvRewriteValidation,
    target_read: crate::planner::imv_rewrite::annotation::TargetReadRequirement,
}

impl SqlImvPlanningInput {
    pub fn new(snapshot: SqlImvRewriteSnapshotHandle, validation: SqlImvRewriteValidation) -> Self {
        Self {
            snapshot,
            validation,
            target_read:
                crate::planner::imv_rewrite::annotation::TargetReadRequirement::ExistingRows,
        }
    }

    pub fn for_append_only(self) -> Self {
        self.with_target_read_requirement(
            crate::planner::imv_rewrite::annotation::TargetReadRequirement::NewOutputRowsOnly,
        )
    }

    pub fn for_content_location(self) -> Self {
        self.with_target_read_requirement(
            crate::planner::imv_rewrite::annotation::TargetReadRequirement::ContentRows,
        )
    }

    pub(crate) fn with_target_read_requirement(
        mut self,
        requirement: crate::planner::imv_rewrite::annotation::TargetReadRequirement,
    ) -> Self {
        self.target_read = requirement;
        self
    }

    pub(crate) fn snapshot(&self) -> &Arc<mv_rewrite::SqlImvRewriteSnapshot> {
        self.snapshot.snapshot()
    }
}

/// Immutable SQL function semantics used by analysis and optimization.
///
/// Selected pure preparation borrows the same installed owner as analysis.
/// Mutable runtime instances remain outside this compiler-facing contract.
pub trait SqlFunctionCatalog: Send + Sync + std::fmt::Debug {
    /// Freeze an owned handle to exactly the immutable catalog used for
    /// analysis so optimizer rewrites cannot consult ambient state.
    fn snapshot(&self) -> Arc<dyn SqlFunctionCatalog>;

    /// Candidate-only admission of the original selected call and its actual
    /// invocation lifecycle. Original catalogues perform no lookup or work.
    /// This does not prepare data or supply absent environment/source facts.
    fn admit_bound_lifecycle_observed(
        &self,
        _binding: &novarocks_functions::ResolvedFunctionBinding,
        _lifecycle: novarocks_functions::PureCallLifecycle,
        _control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<(), novarocks_functions::FunctionBindingError> {
        Ok(())
    }

    /// Final SQL shape with the original argument sources. Only DESCRIBE uses
    /// parameter provenance to defer an unresolved type at this boundary.
    fn admit_call_lifecycle_observed(
        &self,
        binding: &novarocks_functions::ResolvedFunctionBinding,
        _arguments: &[novarocks_functions::FunctionArgument],
        lifecycle: novarocks_functions::PureCallLifecycle,
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<(), novarocks_functions::FunctionBindingError> {
        self.admit_bound_lifecycle_observed(binding, lifecycle, control)
    }

    /// Name diagnostics neither publish a scalar nor authorize a call.
    fn name_diagnostic(&self, _name: &str) -> Option<&novarocks_functions::NameDiagnostic> {
        None
    }

    /// Scalars bound to a caller are evaluated by the analyzer from this
    /// statement's environment before producing a plan constant.
    fn session_scalar(&self, _name: &str) -> Option<&novarocks_functions::SessionScalar> {
        None
    }

    /// Exact time dependencies of the selected scalar, if its declaration
    /// belongs to this SQL catalogue.
    fn scalar_time_dependencies(
        &self,
        _binding: &novarocks_functions::ResolvedFunctionBinding,
    ) -> &[novarocks_scalar_types::SemanticParameterKey] {
        &[]
    }

    /// Actual same-source frozen environment admission. Original catalogues
    /// retain their original path without lookup, preparation or added work.
    fn admit_bound_environment_observed(
        &self,
        _binding: &novarocks_functions::ResolvedFunctionBinding,
        _environment: &[novarocks_scalar_types::SemanticParameterRef],
        _parameters: &novarocks_scalar_types::SemanticParameters,
        _control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<(), novarocks_functions::FunctionBindingError> {
        Ok(())
    }

    /// Borrow the original lexical call facts at the existing fold-parent frontier.
    /// Original catalogues do no work and construct no semantic table here.
    fn admit_authored_environment_observed(
        &self,
        _binding: &crate::binding::SqlFunctionBinding,
        _control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<(), novarocks_functions::FunctionBindingError> {
        Ok(())
    }

    /// Retain this same immutable catalogue with candidate-only scalar presence
    /// admission. No preparation, data evaluation or supported-profile seal is
    /// granted. An already scoped snapshot preserves its one projection.
    fn snapshot_for_scalar_presence(&self) -> Arc<dyn SqlFunctionCatalog> {
        scalar_presence_catalog::scope(self.snapshot())
    }

    /// Borrow the execution catalogue already held by this statement owner.
    fn execution_seal(&self) -> Option<&Arc<novarocks_functions::PureEngineFunctionCatalog>> {
        None
    }

    /// Freeze the original binding owner with the one immutable execution
    /// catalogue supplied by the statement's compilation authority.
    fn snapshot_with_execution(
        &self,
        installed: Arc<novarocks_functions::PureEngineFunctionCatalog>,
    ) -> Arc<dyn SqlFunctionCatalog> {
        scalar_presence_catalog::scope_execution(self.snapshot(), installed)
    }

    /// Retain the original parameter backing identities for one DESCRIBE.
    #[doc(hidden)]
    fn snapshot_for_description(
        &self,
        parameters: Arc<[novarocks_constant_types::ConstantBackingIdentity]>,
    ) -> Arc<dyn SqlFunctionCatalog> {
        scalar_presence_catalog::scope_description(self.snapshot(), parameters)
    }

    /// Instantiate only this exact installed identity and overload. This does
    /// not publish a final physical snapshot or grant call effects/capability.
    fn select_exact_overload_observed(
        &self,
        _function: &novarocks_functions::FunctionId,
        _kind: novarocks_functions::FunctionKind,
        _overload: &novarocks_functions::FunctionOverloadId,
        _request: novarocks_functions::FunctionBindingRequest<'_>,
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<
        Arc<novarocks_functions::FunctionBindingSelection>,
        novarocks_functions::FunctionBindingError,
    > {
        let work = novarocks_scalar_types::CompileCheckpoints::try_new(
            control,
            novarocks_scalar_types::CompilePhase::FunctionSpecialization,
        )?;
        work.finish()?;
        Err(novarocks_functions::FunctionBindingError::MissingBindingDeclaration)
    }

    /// Re-select an exact overload for an authored invocation. Aggregate
    /// windows share their name and signature with ordinary aggregates.
    fn select_exact_for_lifecycle_observed(
        &self,
        function: &novarocks_functions::FunctionId,
        kind: novarocks_functions::FunctionKind,
        overload: &novarocks_functions::FunctionOverloadId,
        request: novarocks_functions::FunctionBindingRequest<'_>,
        _lifecycle: novarocks_functions::PureCallLifecycle,
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<
        Arc<novarocks_functions::FunctionBindingSelection>,
        novarocks_functions::FunctionBindingError,
    > {
        self.select_exact_overload_observed(function, kind, overload, request, control)
    }

    /// Borrow the installed exact overload's base to author control domains.
    /// Full selected preparation must still validate/refine types, constants,
    /// environment and the actual implementation. Metadata-only snapshots
    /// refuse rather than substituting a declaration from a name lookup.
    fn pure_overload_declaration_observed<'a>(
        &'a self,
        _function_id: &novarocks_functions::FunctionId,
        _kind: novarocks_functions::FunctionKind,
        _overload: &novarocks_functions::FunctionOverloadId,
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<
        novarocks_functions::PureOverloadDeclaration<'a>,
        novarocks_functions::FunctionSpecializationFailure,
    > {
        control
            .checkpoint(
                novarocks_scalar_types::CompilePhase::FunctionSpecialization,
                0,
            )
            .map_err(novarocks_functions::FunctionSpecializationFailure::Control)?;
        Err(
            novarocks_functions::FunctionSpecializationFailure::InvalidInput(
                "SQL function snapshot has no installed pure overload declaration owner",
            ),
        )
    }

    /// Prepare the exact selected implementation from this immutable snapshot.
    /// There is no SQL name to resolve again and no declaration-only effect
    /// fallback. An adapter without an installed owner refuses the capability.
    fn prepare_fresh_selected(
        &self,
        _input: novarocks_functions::CallEffectInput<'_>,
        _selected: Arc<novarocks_functions::FunctionBindingSelection>,
        _options: novarocks_functions::PureCallPreparation,
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<
        novarocks_functions::PureCallSpecialization,
        novarocks_functions::FunctionSpecializationFailure,
    > {
        control
            .checkpoint(
                novarocks_scalar_types::CompilePhase::FunctionSpecialization,
                0,
            )
            .map_err(novarocks_functions::FunctionSpecializationFailure::Control)?;
        Err(
            novarocks_functions::FunctionSpecializationFailure::InvalidInput(
                "SQL function snapshot has no installed selected preparation owner",
            ),
        )
    }

    fn resolve_scalar_signature(
        &self,
        name: &str,
        arg_types: &[arrow::datatypes::DataType],
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<
        novarocks_functions::ResolvedFunctionSignature,
        novarocks_functions::FunctionResolutionError,
    >;

    /// Name recognition does not select a typed overload when the catalogue
    /// has declaration metadata. Signature-only callers keep their own probe.
    fn recognizes_scalar_name(
        &self,
        name: &str,
        arg_types: &[arrow::datatypes::DataType],
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<bool, novarocks_functions::FunctionResolutionError> {
        use novarocks_functions::FunctionResolutionError;
        match self.resolve_scalar_signature(name, arg_types, control) {
            Err(FunctionResolutionError::UnknownFunction) => Ok(false),
            Err(error @ FunctionResolutionError::Control(_)) => Err(error),
            _ => Ok(true),
        }
    }

    fn resolve_scalar_binding(
        &self,
        _name: &str,
        _arguments: &[novarocks_functions::FunctionArgument],
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<
        novarocks_functions::ResolvedFunctionBinding,
        novarocks_functions::FunctionBindingError,
    > {
        control.checkpoint(
            novarocks_scalar_types::CompilePhase::FunctionSpecialization,
            0,
        )?;
        Err(novarocks_functions::FunctionBindingError::MissingBindingDeclaration)
    }

    /// Select the original scalar candidate before typing its lexical body.
    fn begin_higher_order_binding(
        &self,
        _name: &str,
        _ordinary: &[novarocks_functions::FunctionArgument],
        _lambda_ordinal: usize,
        _lambda_arities: &[usize],
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<
        novarocks_functions::HigherOrderBindingCandidate,
        novarocks_functions::FunctionBindingError,
    > {
        control.checkpoint(
            novarocks_scalar_types::CompilePhase::FunctionSpecialization,
            0,
        )?;
        Err(novarocks_functions::FunctionBindingError::MissingBindingDeclaration)
    }

    /// Finalize only the original candidate with its actual converted arguments.
    fn finish_higher_order_binding(
        &self,
        _candidate: &novarocks_functions::HigherOrderBindingCandidate,
        _request: novarocks_functions::FunctionBindingRequest<'_>,
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<
        novarocks_functions::ResolvedFunctionBinding,
        novarocks_functions::FunctionBindingError,
    > {
        control.checkpoint(
            novarocks_scalar_types::CompilePhase::FunctionSpecialization,
            0,
        )?;
        Err(novarocks_functions::FunctionBindingError::MissingBindingDeclaration)
    }

    /// The grammar has already identified this closed built-in operator.
    fn resolve_scalar_operator_binding(
        &self,
        _operator: novarocks_scalar_types::OperatorFunction,
        _request: novarocks_functions::FunctionBindingRequest<'_>,
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<
        novarocks_functions::ResolvedFunctionBinding,
        novarocks_functions::FunctionBindingError,
    > {
        control.checkpoint(
            novarocks_scalar_types::CompilePhase::FunctionSpecialization,
            0,
        )?;
        Err(novarocks_functions::FunctionBindingError::MissingBindingDeclaration)
    }

    /// Resolve syntax-owned scalar calls by identity before argument conversion.
    fn resolve_trusted_scalar_binding(
        &self,
        _function: &novarocks_functions::FunctionId,
        _request: novarocks_functions::FunctionBindingRequest<'_>,
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<
        novarocks_functions::ResolvedFunctionBinding,
        novarocks_functions::FunctionBindingError,
    > {
        control.checkpoint(
            novarocks_scalar_types::CompilePhase::FunctionSpecialization,
            0,
        )?;
        Err(novarocks_functions::FunctionBindingError::MissingBindingDeclaration)
    }

    /// Resolve the already selected overload against the converted inputs.
    fn finish_scalar_binding(
        &self,
        _function: &novarocks_functions::FunctionId,
        _overload: &novarocks_functions::FunctionOverloadId,
        _request: novarocks_functions::FunctionBindingRequest<'_>,
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<
        novarocks_functions::ResolvedFunctionBinding,
        novarocks_functions::FunctionBindingError,
    > {
        control.checkpoint(
            novarocks_scalar_types::CompilePhase::FunctionSpecialization,
            0,
        )?;
        Err(novarocks_functions::FunctionBindingError::MissingBindingDeclaration)
    }

    /// Explicit result syntax requires a declaring binder capability.
    fn resolve_scalar_binding_with_expected_result(
        &self,
        _name: &str,
        _arguments: &[novarocks_functions::FunctionArgument],
        _expected: &novarocks_functions::FunctionValueType,
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<
        novarocks_functions::ResolvedFunctionBinding,
        novarocks_functions::FunctionBindingError,
    > {
        control.checkpoint(
            novarocks_scalar_types::CompilePhase::FunctionSpecialization,
            0,
        )?;
        Err(novarocks_functions::FunctionBindingError::MissingBindingDeclaration)
    }

    fn resolve_array_common_coercion_binding(
        &self,
        _argument: &novarocks_functions::FunctionArgument,
        _target: &novarocks_functions::FunctionValueType,
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<
        novarocks_functions::ResolvedFunctionBinding,
        novarocks_functions::FunctionBindingError,
    > {
        control.checkpoint(
            novarocks_scalar_types::CompilePhase::FunctionSpecialization,
            0,
        )?;
        Err(novarocks_functions::FunctionBindingError::MissingBindingDeclaration)
    }

    fn resolve_value_conversion_binding(
        &self,
        _argument: &novarocks_functions::FunctionArgument,
        _target: &novarocks_functions::FunctionValueType,
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<
        novarocks_functions::ResolvedFunctionBinding,
        novarocks_functions::FunctionBindingError,
    > {
        control.checkpoint(
            novarocks_scalar_types::CompilePhase::FunctionSpecialization,
            0,
        )?;
        Err(novarocks_functions::FunctionBindingError::MissingBindingDeclaration)
    }

    /// Planner-only normalization selected after JSON membership admission.
    fn resolve_json_canonical_key_binding(
        &self,
        _argument: &novarocks_functions::FunctionArgument,
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<
        novarocks_functions::ResolvedFunctionBinding,
        novarocks_functions::FunctionBindingError,
    > {
        control.checkpoint(
            novarocks_scalar_types::CompilePhase::FunctionSpecialization,
            0,
        )?;
        Err(novarocks_functions::FunctionBindingError::MissingBindingDeclaration)
    }

    /// Planner-only normalization for a proven ordinary JSON relation key.
    fn resolve_json_canonical_key_view_binding(
        &self,
        _argument: &novarocks_functions::FunctionArgument,
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<
        novarocks_functions::ResolvedFunctionBinding,
        novarocks_functions::FunctionBindingError,
    > {
        control.checkpoint(
            novarocks_scalar_types::CompilePhase::FunctionSpecialization,
            0,
        )?;
        Err(novarocks_functions::FunctionBindingError::MissingBindingDeclaration)
    }

    fn resolve_window_binding(
        &self,
        _name: &str,
        _arguments: &[novarocks_functions::FunctionArgument],
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<
        novarocks_functions::ResolvedFunctionBinding,
        novarocks_functions::FunctionBindingError,
    > {
        control.checkpoint(
            novarocks_scalar_types::CompilePhase::FunctionSpecialization,
            0,
        )?;
        Err(novarocks_functions::FunctionBindingError::MissingBindingDeclaration)
    }

    /// Freeze the original window overload against its converted channels.
    fn finish_window_binding(
        &self,
        original: &novarocks_functions::ResolvedFunctionBinding,
        arguments: &[novarocks_functions::FunctionArgument],
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<
        novarocks_functions::ResolvedFunctionBinding,
        novarocks_functions::FunctionBindingError,
    > {
        use novarocks_functions::{FunctionBindingError, FunctionBindingRequest, FunctionKind};
        if original.kind != FunctionKind::Window
            || original.logical_argument_count != arguments.len()
        {
            return Err(FunctionBindingError::NoMatchingOverload);
        }
        let selected = self.select_exact_overload_observed(
            &original.function_id,
            FunctionKind::Window,
            &original.selected.overload,
            FunctionBindingRequest {
                arguments,
                logical_argument_count: arguments.len(),
                expected_result_type: None,
            },
            control,
        )?;
        Ok(novarocks_functions::ResolvedFunctionBinding {
            selected: selected.as_ref().clone(),
            ..original.clone()
        })
    }

    fn resolve_table_binding(
        &self,
        _name: &str,
        _arguments: &[novarocks_functions::FunctionArgument],
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<
        novarocks_functions::ResolvedFunctionBinding,
        novarocks_functions::FunctionBindingError,
    > {
        control.checkpoint(
            novarocks_scalar_types::CompilePhase::FunctionSpecialization,
            0,
        )?;
        Err(novarocks_functions::FunctionBindingError::MissingBindingDeclaration)
    }

    fn contains_aggregate(&self, name: &str) -> bool;

    /// Whether the exact catalogue owns this public Window function name.
    fn contains_window(&self, _name: &str) -> bool {
        false
    }

    fn resolve_distinct_aggregate(
        &self,
        _name: &str,
        _request: novarocks_functions::FunctionBindingRequest<'_>,
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<
        novarocks_functions::ResolvedFunctionBinding,
        novarocks_functions::FunctionBindingError,
    > {
        control.checkpoint(
            novarocks_scalar_types::CompilePhase::FunctionSpecialization,
            0,
        )?;
        Err(novarocks_functions::FunctionBindingError::MissingBindingDeclaration)
    }

    fn resolve_aggregate_binding(
        &self,
        _name: &str,
        _logical_argument_count: usize,
        _arguments: &[novarocks_functions::FunctionArgument],
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<
        novarocks_functions::ResolvedFunctionBinding,
        novarocks_functions::FunctionBindingError,
    > {
        control.checkpoint(
            novarocks_scalar_types::CompilePhase::FunctionSpecialization,
            0,
        )?;
        Err(novarocks_functions::FunctionBindingError::MissingBindingDeclaration)
    }

    /// Select the logical inputs to an aggregate used with OVER. The final
    /// invocation admits the selected overload with its window modifiers.
    fn select_window_aggregate(
        &self,
        name: &str,
        request: novarocks_functions::FunctionBindingRequest<'_>,
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<
        novarocks_functions::ResolvedFunctionBinding,
        novarocks_functions::FunctionBindingError,
    > {
        self.resolve_aggregate_binding(
            name,
            request.logical_argument_count,
            request.arguments,
            control,
        )
    }

    fn resolve_aggregate_binding_trusted(
        &self,
        name: &str,
        logical_argument_count: usize,
        arguments: &[novarocks_functions::FunctionArgument],
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<
        novarocks_functions::ResolvedFunctionBinding,
        novarocks_functions::FunctionBindingError,
    > {
        self.resolve_aggregate_binding(name, logical_argument_count, arguments, control)
    }

    fn resolve_aggregate_signature(
        &self,
        name: &str,
        arg_types: &[arrow::datatypes::DataType],
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<
        novarocks_functions::ResolvedAggregateSignature,
        novarocks_functions::FunctionResolutionError,
    >;

    /// Resolve the declared logical overload, then materialize the exact
    /// executable update signature. The latter may append function ORDER BY
    /// channels without changing logical SQL arity.
    fn resolve_aggregate_update_signature(
        &self,
        name: &str,
        logical_arg_types: &[arrow::datatypes::DataType],
        update_arg_types: &[arrow::datatypes::DataType],
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<
        novarocks_functions::ResolvedAggregateSignature,
        novarocks_functions::FunctionResolutionError,
    > {
        control.checkpoint(
            novarocks_scalar_types::CompilePhase::FunctionSpecialization,
            0,
        )?;
        if logical_arg_types != update_arg_types {
            return Err(novarocks_functions::FunctionResolutionError::BadSignature(
                "function catalog does not support ordered aggregate update signatures".into(),
            ));
        }
        self.resolve_aggregate_signature(name, logical_arg_types, control)
    }

    fn resolve_aggregate_trusted(
        &self,
        name: &str,
        arg_types: &[arrow::datatypes::DataType],
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<
        novarocks_functions::ResolvedAggregateSignature,
        novarocks_functions::FunctionResolutionError,
    >;

    fn volatility(&self, name: &str) -> novarocks_functions::FunctionVolatility;
}

pub use crate::common::expr::{BinOp, LiteralValue};
pub(crate) mod materialized_values;
pub use materialized_values::{
    SqlConstantExpressionSite, SqlConstantExpressionStep, SqlConstantQueryStep,
    SqlExpressionConstant, SqlExpressionConstants, SqlRelationStep,
};
mod fold_observation;
pub use fold_observation::SqlFoldDependencyObserver;
pub(crate) mod selected_scalar_call;

/// Outer author failures stay distinct from a normal optional row-data result.
/// Kernel strings are not interpreted to infer a control category.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum SqlConstantEvaluationError {
    Control(novarocks_scalar_types::CompileControlError),
    Constant(novarocks_functions::ConstantError),
    Source(novarocks_failure_types::SharedFailureCause),
    /// An outer evaluator failure is fatal even when its producer fact is Data.
    Outer(novarocks_failure_types::SharedFailureCause),
}

impl SqlConstantEvaluationError {
    pub fn outer_domain<E>(source: E) -> Self
    where
        E: std::error::Error + novarocks_failure_types::FailureProjection + Send + Sync + 'static,
    {
        Self::Outer(novarocks_failure_types::SharedFailureCause::new(source))
    }

    pub fn from_domain<E>(source: E) -> Self
    where
        E: std::error::Error + novarocks_failure_types::FailureProjection + Send + Sync + 'static,
    {
        Self::Source(novarocks_failure_types::SharedFailureCause::new(source))
    }
}

impl From<novarocks_scalar_types::CompileControlError> for SqlConstantEvaluationError {
    fn from(error: novarocks_scalar_types::CompileControlError) -> Self {
        Self::Control(error)
    }
}

impl From<novarocks_functions::ConstantError> for SqlConstantEvaluationError {
    fn from(error: novarocks_functions::ConstantError) -> Self {
        match error {
            novarocks_functions::ConstantError::Control(error) => Self::Control(error),
            error => Self::Constant(error),
        }
    }
}

impl From<novarocks_scalar_types::ValueTypeError> for SqlConstantEvaluationError {
    fn from(error: novarocks_scalar_types::ValueTypeError) -> Self {
        Self::from_domain(error)
    }
}

impl fmt::Display for SqlConstantEvaluationError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Control(error) => error.fmt(f),
            Self::Constant(error) => error.fmt(f),
            Self::Source(error) | Self::Outer(error) => error.fmt(f),
        }
    }
}

impl std::error::Error for SqlConstantEvaluationError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Control(source) => Some(source),
            Self::Constant(source) => Some(source),
            Self::Source(source) | Self::Outer(source) => Some(source),
        }
    }
}

/// Statement material already owned by the SQL boundary.
///
/// The public constructors accept only parsed syntax. SQL-internal logical
/// re-entry is intentionally represented by a private variant so application
/// code cannot smuggle a mutable logical tree or column factory back across
/// the compiler boundary.
#[derive(Clone, Debug)]
pub struct SqlStatementInput {
    kind: SqlStatementInputKind,
    prepared_parameters: Option<Arc<SqlPreparedParameters>>,
}

#[derive(Clone, Debug)]
#[expect(
    clippy::large_enum_variant,
    reason = "The inline SQL plan payload avoids an allocation at the compiler handoff boundary."
)]
enum SqlStatementInputKind {
    ParsedQuery(Box<novarocks_sql_parser::ast::Query>),
    AdmittedSessionQuery(Box<novarocks_sql_parser::ast::Query>),
    StatementSystemRelationQuery {
        query: Box<novarocks_sql_parser::ast::Query>,
        source: StatementSystemRelationSource,
    },
    MaterializedValuesQuery {
        query: Box<novarocks_sql_parser::ast::Query>,
        source: materialized_values::MaterializedValues,
    },
    /// A SQL-owned logical transformation that must re-enter the canonical
    /// optimizer kernel without reopening catalog resolution.  Application
    /// code uses this only after compiler-produced logical facts have been
    /// transformed by SQL-owned MV planning.
    LogicalPlan {
        plan: crate::planner::logical::LogicalPlanNode,
        factory: crate::column_id::ColumnRefFactory,
        root_semantics: root_output::RootOutputSemantics,
    },
}

impl SqlStatementInput {
    pub fn parsed_query(query: Box<novarocks_sql_parser::ast::Query>) -> Self {
        Self {
            kind: SqlStatementInputKind::ParsedQuery(query),
            prepared_parameters: None,
        }
    }

    /// The caller has already evaluated the root's session property expressions
    /// and supplies their effective settings in the statement's SqlSessionContext.
    pub fn query_with_admitted_session(query: Box<novarocks_sql_parser::ast::Query>) -> Self {
        Self {
            kind: SqlStatementInputKind::AdmittedSessionQuery(query),
            prepared_parameters: None,
        }
    }

    pub fn with_prepared_parameters(mut self, parameters: Arc<SqlPreparedParameters>) -> Self {
        self.prepared_parameters = Some(parameters);
        self
    }

    fn root_session_admitted(&self) -> bool {
        matches!(
            &self.kind,
            SqlStatementInputKind::AdmittedSessionQuery(_)
                | SqlStatementInputKind::StatementSystemRelationQuery { .. }
        )
    }

    pub fn quoted_metadata_catalogs(
        &self,
        session: &SqlSessionContext,
        control: &SqlCompileControl,
    ) -> Result<Vec<novarocks_connector_types::CatalogName>, SqlCompileError> {
        match &self.kind {
            SqlStatementInputKind::ParsedQuery(query)
            | SqlStatementInputKind::AdmittedSessionQuery(query)
            | SqlStatementInputKind::MaterializedValuesQuery { query, .. } => {
                quoted_metadata_catalogs(
                    query,
                    session.current_catalog.as_deref(),
                    &session.current_database,
                    control,
                )
            }
            SqlStatementInputKind::StatementSystemRelationQuery { query, .. } => {
                completion_catalog::quoted_metadata_catalogs_with_statement_relation(
                    query,
                    session.current_catalog.as_deref(),
                    &session.current_database,
                    control,
                )
            }
            SqlStatementInputKind::LogicalPlan { .. } => Ok(Vec::new()),
        }
    }

    /// Bind a trusted SHOW rewrite to its own root FROM table and frozen type
    /// declaration. Public SQL admission has no input for this relation.
    pub fn query_with_statement_system_relation(
        query: Box<novarocks_sql_parser::ast::Query>,
        kind: crate::system_table::StatementSystemRelation,
        declaration: Arc<crate::system_table::SystemTableDeclaration>,
    ) -> Result<Self, SqlCompileError> {
        statement_system_relation_site(&query)?;
        Ok(Self {
            kind: SqlStatementInputKind::StatementSystemRelationQuery {
                query,
                source: StatementSystemRelationSource { kind, declaration },
            },
            prepared_parameters: None,
        })
    }

    /// Bind complete constants to exact expressions of the same owned query.
    /// Other syntax uses its original analyzer and evaluation semantics.
    pub fn query_with_expression_constants(
        query: Box<novarocks_sql_parser::ast::Query>,
        constants: SqlExpressionConstants,
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<Self, SqlCompileError> {
        let source = materialized_values::MaterializedValues::try_new_expressions(
            &query, constants, control,
        )?;
        Ok(Self {
            kind: SqlStatementInputKind::MaterializedValuesQuery { query, source },
            prepared_parameters: None,
        })
    }

    pub(crate) fn logical_plan(
        plan: crate::planner::logical::LogicalPlanNode,
        factory: crate::column_id::ColumnRefFactory,
        root_semantics: root_output::RootOutputSemantics,
    ) -> Self {
        Self {
            kind: SqlStatementInputKind::LogicalPlan {
                plan,
                factory,
                root_semantics,
            },
            prepared_parameters: None,
        }
    }
}

/// The compiler result shape required by the caller.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum SqlCompileIntent {
    Query,
    Explain {
        level: ExplainLevel,
        analyze: bool,
    },
    AnalyzeOnly,
    LogicalOnly,
    IcebergWrite {
        root_distribution: RootDistributionRequirement,
    },
    ChangeStreamWrite,
}

/// Who reads the root rows of one separately compiled query. Only the statement
/// that owns the query knows this. The compile intent does not: a materialized
/// view refresh writes its result, yet its root is still the stored definition.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum SqlQueryRootUse {
    /// The root ORDER BY orders the rows that the query returns.
    #[default]
    Result,
    /// INSERT and CTAS write the root rows. A table does not keep their order.
    WriteSource,
}

/// A SQL-owned replacement for write-planning callbacks.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum RootDistributionRequirement {
    Any,
    ShuffleOutputOrdinal(usize),
    ShuffleOutputName(String),
}

/// SQL-relevant session state frozen at statement admission.
#[derive(Clone, Debug, PartialEq)]
pub struct SqlSessionContext {
    /// Relation lookup uses these names, including any defaults from admission.
    /// Caller session expressions consume the original facts in `sql_semantics`.
    pub current_catalog: Option<String>,
    pub current_database: String,
    pub optimizer_settings: SessionOptimizerSettings,
    pub sql_semantics: crate::sql_mode::SqlSemanticSettings,
}

/// The execution environment selected for SQL planning.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SqlPlanningEnvironment {
    Distributed,
    NotApplicable,
}

/// Actual analysis boundaries of the final-plan completion driver. The planning
/// owner times its own segments, because they also cover encoding and rendering.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SqlFinalPlanEvent {
    AnalysisStarted,
    AnalysisFinished,
}

/// Passive observation only. Compilation takes no authority from the observer.
pub type SqlFinalPlanObserver = dyn Fn(SqlFinalPlanEvent) + Send + Sync;

/// Creates an optional path fold's opaque allocation host from original statement custody.
pub type SqlJsonPathFoldAllocator = dyn Fn(
        &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<
        Arc<dyn novarocks_functions::AggregateStateAllocator>,
        novarocks_scalar_types::CompileControlError,
    > + Send
    + Sync;

/// Request control observed by compiler phases with an optional path-only host.
#[derive(Clone)]
pub struct SqlCompileControl {
    deadline: Option<Instant>,
    cancellation: Arc<dyn SqlCancellationObservation>,
    fold_dependency_observer: Option<Arc<dyn SqlFoldDependencyObserver>>,
    json_path_fold_allocator: Option<Arc<SqlJsonPathFoldAllocator>>,
    final_plan_observer: Option<Arc<SqlFinalPlanObserver>>,
    rule_statistics_observer: Option<Arc<SqlRuleStatisticsObserver>>,
}

struct SqlNeverCancelled;

impl SqlCancellationObservation for SqlNeverCancelled {
    fn is_cancelled(&self) -> bool {
        false
    }
}

impl SqlCompileControl {
    pub fn new(
        deadline: Option<Instant>,
        cancellation: Arc<dyn SqlCancellationObservation>,
    ) -> Self {
        Self {
            deadline,
            cancellation,
            fold_dependency_observer: None,
            json_path_fold_allocator: None,
            final_plan_observer: None,
            rule_statistics_observer: None,
        }
    }

    /// Explicitly unbounded control for an already-admitted SQL logical
    /// transformation.  It is not an execution fallback: callers that have
    /// a request control must still pass its deadline and cancellation view.
    pub fn unbounded() -> Self {
        Self {
            deadline: None,
            cancellation: Arc::new(SqlNeverCancelled),
            fold_dependency_observer: None,
            json_path_fold_allocator: None,
            final_plan_observer: None,
            rule_statistics_observer: None,
        }
    }

    /// Attach this request's observer; preserve its original control sources.
    /// The host owns admission. This attachment grants no capacity.
    pub fn with_fold_dependency_observer(
        mut self,
        observer: Arc<dyn SqlFoldDependencyObserver>,
    ) -> Self {
        self.fold_dependency_observer = Some(observer);
        self
    }
    pub fn with_final_plan_observer(mut self, observer: Arc<SqlFinalPlanObserver>) -> Self {
        self.final_plan_observer = Some(observer);
        self
    }

    /// Attach a lazy allocation author for this statement's SQL/JSON path folds.
    pub fn with_json_path_fold_allocator(
        mut self,
        allocator: Arc<SqlJsonPathFoldAllocator>,
    ) -> Self {
        self.json_path_fold_allocator = Some(allocator);
        self
    }

    pub(crate) fn json_path_fold_allocator(&self) -> Option<&Arc<SqlJsonPathFoldAllocator>> {
        self.json_path_fold_allocator.as_ref()
    }

    /// Receive what each planning call recorded about its rules and steps. One
    /// statement may hand over several times, also after a failure.
    pub fn with_rule_statistics_observer(
        mut self,
        observer: Arc<SqlRuleStatisticsObserver>,
    ) -> Self {
        self.rule_statistics_observer = Some(observer);
        self
    }

    pub(crate) fn rule_statistics_observer(&self) -> Option<&Arc<SqlRuleStatisticsObserver>> {
        self.rule_statistics_observer.as_ref()
    }

    fn observe_final_plan(&self, event: SqlFinalPlanEvent) {
        if let Some(observer) = &self.final_plan_observer {
            observer(event);
        }
    }

    pub(crate) fn fold_dependency_observer(&self) -> Option<&Arc<dyn SqlFoldDependencyObserver>> {
        self.fold_dependency_observer.as_ref()
    }
    pub(crate) fn check(&self) -> Result<(), SqlCompileError> {
        novarocks_scalar_types::PureCompileControl::checkpoint(
            self,
            novarocks_scalar_types::CompilePhase::Validate,
            0,
        )
        .map_err(Self::compile_error)
    }

    pub const fn deadline(&self) -> Option<Instant> {
        self.deadline
    }

    fn compile_error(error: novarocks_scalar_types::CompileControlError) -> SqlCompileError {
        match error {
            novarocks_scalar_types::CompileControlError::Source(source) => {
                SqlCompileError::CompilationSource(source)
            }
            novarocks_scalar_types::CompileControlError::Cancelled => SqlCompileError::Cancelled,
            novarocks_scalar_types::CompileControlError::DeadlineExceeded => {
                SqlCompileError::DeadlineExceeded
            }
            novarocks_scalar_types::CompileControlError::ResourceExhausted => {
                SqlCompileError::ResourceExhausted
            }
        }
    }
}

impl novarocks_scalar_types::PureCompileControl for SqlCompileControl {
    fn checkpoint(
        &self,
        _phase: novarocks_scalar_types::CompilePhase,
        _work_units: u32,
    ) -> Result<(), novarocks_scalar_types::CompileControlError> {
        use novarocks_scalar_types::CompileControlError;
        // Request control observes the existing cancellation/deadline source.
        // Structural/work admission remains with the operation's policy; no
        // independent optimizer or constant-factory wallet is created here.
        if self.cancellation.is_cancelled() {
            return Err(CompileControlError::Cancelled);
        }
        if self
            .deadline
            .is_some_and(|deadline| Instant::now() >= deadline)
        {
            return Err(CompileControlError::DeadlineExceeded);
        }
        Ok(())
    }
}

/// Immutable input for the catalog-touching analysis/materialization phase.
/// Statistics are deliberately absent because exact binding tokens do not
/// exist until this phase has completed.
pub struct SqlAnalyzeRequest<'a> {
    pub(crate) write_assignments: Option<Arc<SqlWriteAssignments>>,
    analysis_purpose: QueryAnalysisPurpose,
    root_use: SqlQueryRootUse,
    pub(crate) statement: SqlStatementInput,
    pub(crate) intent: SqlCompileIntent,
    pub(crate) session: SqlSessionContext,
    pub(crate) environment: SqlPlanningEnvironment,
    pub(crate) catalog: Option<&'a dyn SqlCatalogSnapshot>,
    pub(crate) functions: Option<&'a dyn SqlFunctionCatalog>,
    pub(crate) owned_functions: Option<Arc<dyn SqlFunctionCatalog>>,

    pub(crate) sealed_functions: Arc<novarocks_functions::PureEngineFunctionCatalog>,
    pub(crate) constant_policy: novarocks_functions::ConstantValidation,
    pub(crate) mv_rewrite: Option<&'a MvRewriteDefinitionIndex>,
    pub(crate) imv_rewrite: Option<&'a SqlImvPlanningInput>,
    pub(crate) relation_arguments: Option<&'a relation_arguments::RelationArgumentPass>,
    pub(crate) control: SqlCompileControl,
}

impl<'a> SqlAnalyzeRequest<'a> {
    pub(crate) fn with_analysis_purpose(mut self, purpose: QueryAnalysisPurpose) -> Self {
        self.analysis_purpose = purpose;
        self
    }

    pub fn with_root_use(mut self, root_use: SqlQueryRootUse) -> Self {
        self.root_use = root_use;
        self
    }

    pub fn with_write_assignments(
        mut self,
        assignments: Arc<SqlWriteAssignments>,
    ) -> Result<Self, SqlCompileError> {
        self.control.check()?;
        if !matches!(
            &self.intent,
            SqlCompileIntent::IcebergWrite { .. } | SqlCompileIntent::ChangeStreamWrite
        ) || !matches!(
            &self.statement.kind,
            SqlStatementInputKind::ParsedQuery(_)
                | SqlStatementInputKind::MaterializedValuesQuery { .. }
        ) || self.write_assignments.is_some()
        {
            return Err(SqlCompileError::InvalidRequest(
                "write assignments require one original DML query source".into(),
            ));
        }
        self.write_assignments = Some(assignments);
        Ok(self)
    }

    pub fn new(
        statement: SqlStatementInput,
        intent: SqlCompileIntent,
        session: SqlSessionContext,
        environment: SqlPlanningEnvironment,
        catalog: &'a dyn SqlCatalogSnapshot,
        functions: &'a dyn SqlFunctionCatalog,
        sealed_functions: Arc<novarocks_functions::PureEngineFunctionCatalog>,
        mv_rewrite: Option<&'a MvRewriteDefinitionIndex>,
        constant_policy: novarocks_functions::ConstantValidation,
        control: SqlCompileControl,
    ) -> Self {
        let analysis_purpose = match &intent {
            SqlCompileIntent::IcebergWrite { .. } | SqlCompileIntent::ChangeStreamWrite => {
                QueryAnalysisPurpose::WriteSource
            }
            _ => QueryAnalysisPurpose::Ordinary,
        };
        Self {
            write_assignments: None,
            analysis_purpose,
            root_use: SqlQueryRootUse::Result,
            statement,
            intent,
            session,
            environment,
            catalog: Some(catalog),
            functions: Some(functions),
            owned_functions: None,

            sealed_functions,
            constant_policy,
            mv_rewrite,
            imv_rewrite: None,
            relation_arguments: None,
            control,
        }
    }

    /// Build a phase-one request for an already SQL-owned logical plan. It has
    /// no catalog, function, or MV-candidate capability and therefore cannot
    /// materialize another binding.
    ///
    /// Constant evaluation stays available: it materializes no binding and
    /// touches no catalog, and withholding it would make a re-entered plan
    /// fold differently from the same plan compiled directly.
    pub(crate) fn new_logical(
        plan: crate::planner::logical::LogicalPlanNode,
        factory: crate::column_id::ColumnRefFactory,
        root_semantics: root_output::RootOutputSemantics,
        intent: SqlCompileIntent,
        session: SqlSessionContext,
        environment: SqlPlanningEnvironment,
        sealed_functions: Arc<novarocks_functions::PureEngineFunctionCatalog>,

        constant_policy: novarocks_functions::ConstantValidation,
        control: SqlCompileControl,
    ) -> Self {
        Self {
            write_assignments: None,
            analysis_purpose: QueryAnalysisPurpose::Ordinary,
            root_use: SqlQueryRootUse::Result,
            statement: SqlStatementInput::logical_plan(plan, factory, root_semantics),
            intent,
            session,
            environment,
            catalog: None,
            functions: None,
            owned_functions: None,

            sealed_functions,
            constant_policy,
            mv_rewrite: None,
            imv_rewrite: None,
            relation_arguments: None,
            control,
        }
    }

    fn freeze_scalar_presence_scope(&mut self) {
        // Retain the same original catalogue after the original entry control check.
        let scoped = self
            .function_catalog()
            .map(|functions| functions.snapshot_with_execution(Arc::clone(&self.sealed_functions)));
        self.functions = None;
        self.owned_functions = scoped;
    }

    pub(crate) fn check_control(&self) -> Result<(), SqlCompileError> {
        self.control.check()
    }

    /// Borrow the original request control for subsequent diagnostics.
    pub fn control(&self) -> &SqlCompileControl {
        &self.control
    }

    pub(crate) fn with_function_catalog(mut self, functions: Arc<dyn SqlFunctionCatalog>) -> Self {
        self.owned_functions = Some(functions);
        self
    }

    fn function_catalog(&self) -> Option<&dyn SqlFunctionCatalog> {
        self.functions.or(self.owned_functions.as_deref())
    }

    pub(crate) fn with_imv_rewrite(mut self, input: &'a SqlImvPlanningInput) -> Self {
        self.imv_rewrite = Some(input);
        self
    }
}

/// Opaque, move-only compiler state returned after every catalog-touching
/// analysis path has closed its request-local binding set.
pub struct SqlAnalyzedQuery {
    root_semantics: root_output::RootOutputSemantics,
    logical_plan: crate::planner::logical::LogicalPlanNode,
    factory: crate::column_id::ColumnRefFactory,
    intent: SqlCompileIntent,
    settings: SessionOptimizerSettings,
    semantic_settings: crate::sql_mode::SqlSemanticSettings,
    /// Policy of the admitted root scope for calls synthesized after analysis.
    /// Existing calls retain their own scope policy in `SqlFunctionBinding`.
    decimal_overflow_policy: novarocks_scalar_types::DecimalOverflowPolicy,
    change_stream: crate::planner::imv_rewrite::change_stream::ImvChangeStreamDescriptor,
    mv_rewrite: mv_rewrite::SqlMvRewriteAnalysis,
    function_catalog: Arc<dyn SqlFunctionCatalog>,
    /// Carried from the analyze request because folding runs in the optimize
    /// phase, which outlives the analyze request borrow.
    sealed_functions: Arc<novarocks_functions::PureEngineFunctionCatalog>,
    constant_policy: novarocks_functions::ConstantValidation,
}

impl SqlAnalyzedQuery {
    /// Attach the read-only target probe to an already signed relation of
    /// complete visible tuples. The caller owns their state-change window.
    pub fn for_mv_content_verification(
        self,
        target: &SqlMvContentApplyTarget,
        control: &SqlCompileControl,
    ) -> Result<Self, SqlCompileError> {
        self.with_mv_content_apply(target, control, true)
    }

    pub(crate) fn logical_plan_mut_for_mv_partition_sources(
        &mut self,
    ) -> &mut crate::planner::logical::LogicalPlanNode {
        &mut self.logical_plan
    }

    pub(crate) fn into_mv_content_change_stream(
        self,
        target: &SqlMvContentApplyTarget,
        control: &SqlCompileControl,
    ) -> Result<Self, SqlCompileError> {
        let mut analyzed = self.with_mv_content_apply(target, control, false)?;
        analyzed.intent = SqlCompileIntent::ChangeStreamWrite;
        Ok(analyzed)
    }

    fn with_mv_content_apply(
        mut self,
        target: &SqlMvContentApplyTarget,
        control: &SqlCompileControl,
        verify_only: bool,
    ) -> Result<Self, SqlCompileError> {
        use std::{cell::RefCell, rc::Rc};
        if self.intent != SqlCompileIntent::Query {
            return Err(SqlCompileError::InvalidRequest(
                "MV content apply requires an analyzed signed producer".into(),
            ));
        }
        control.check()?;
        let factory = Rc::new(RefCell::new(self.factory));
        let mut rewrite =
            crate::optimizer::rewrite::context::RewriteContext::for_mv_refresh_with_settings(
                self.settings.clone(),
                self.decimal_overflow_policy,
                control,
            );
        rewrite.set_column_ref_factory(Rc::clone(&factory));
        rewrite.set_function_catalog(Arc::clone(&self.function_catalog));
        self.logical_plan = crate::planner::imv_rewrite::content_apply::assemble_for_target(
            self.logical_plan,
            target,
            &rewrite,
            verify_only,
        )?;
        drop(rewrite);
        self.factory = Rc::try_unwrap(factory)
            .map_err(|_| {
                SqlCompileError::Compilation(
                    "MV content application retained its original column factory".into(),
                )
            })?
            .into_inner();
        self.mv_rewrite = mv_rewrite::SqlMvRewriteAnalysis::empty(self.constant_policy);
        self.root_semantics = Self::generated_root_semantics(&self.logical_plan)?;
        control.check()?;
        Ok(self)
    }

    fn generated_root_semantics(
        plan: &crate::planner::logical::LogicalPlanNode,
    ) -> Result<root_output::RootOutputSemantics, SqlCompileError> {
        let columns = crate::planner::plan_output_columns(plan)?;
        let names = columns
            .iter()
            .map(|column| Some(column.name.clone()))
            .collect();
        Ok(root_output::RootOutputSemantics::from_declared_names(
            &columns, names,
        )?)
    }

    pub(crate) fn rewrite_private_aggregate_state(
        &mut self,
        private: crate::mv_refresh::first_refresh::private_aggregate::PrivateAggregateComputation,
        control: &SqlCompileControl,
    ) -> Result<(), SqlCompileError> {
        let plan = crate::mv_refresh::first_refresh::private_aggregate::rewrite(
            private,
            &self.logical_plan,
            &mut self.factory,
            &self.sealed_functions,
            self.decimal_overflow_policy,
            self.constant_policy,
            control,
        )?;
        self.root_semantics = Self::generated_root_semantics(&plan)?;
        self.logical_plan = plan;
        Ok(())
    }

    #[allow(dead_code)]
    pub(crate) fn rewrite_private_distinct_repair(
        &mut self,
        layout: &crate::planning::mv_aggregate_layout::SqlMvAggregateStateTableLayout,
        source: &crate::mv_refresh::first_refresh::private_aggregate::StateWindow,
        occurrence: SqlMvRelationOccurrenceId,
        sliced_to: Option<&crate::mv_refresh::first_refresh::SqlMvPartitionSourceBinding>,
        target: &SqlMvContentApplyTarget,
        control: &SqlCompileControl,
    ) -> Result<crate::planner::physical::required_repair_scope::RequiredRepairScope, SqlCompileError>
    {
        use crate::mv_refresh::first_refresh::private_aggregate::DistinctRepairSource;
        self.rewrite_private_distinct_repair_source(
            layout,
            DistinctRepairSource::Single {
                window: source,
                occurrence,
                sliced_to,
            },
            target,
            control,
        )
    }

    pub(crate) fn rewrite_private_distinct_repair_source(
        &mut self,
        layout: &crate::planning::mv_aggregate_layout::SqlMvAggregateStateTableLayout,
        source: crate::mv_refresh::first_refresh::private_aggregate::DistinctRepairSource<'_>,
        target: &SqlMvContentApplyTarget,
        control: &SqlCompileControl,
    ) -> Result<crate::planner::physical::required_repair_scope::RequiredRepairScope, SqlCompileError>
    {
        let (plan, claim) =
            crate::mv_refresh::first_refresh::private_aggregate::rewrite_distinct_repair_candidate(
                &self.logical_plan,
                layout,
                source,
                target,
                &mut self.factory,
                &self.sealed_functions,
                self.decimal_overflow_policy,
                self.constant_policy,
                control,
            )?;
        self.root_semantics = Self::generated_root_semantics(&plan)?;
        self.logical_plan = plan;
        Ok(claim)
    }

    pub(crate) fn rewrite_private_scoped_extrema(
        &mut self,
        layout: &crate::planning::mv_aggregate_layout::SqlMvAggregateStateTableLayout,
        source: &crate::mv_refresh::first_refresh::private_aggregate::StateWindow,
        occurrence: SqlMvRelationOccurrenceId,
        sliced_to: Option<&crate::mv_refresh::first_refresh::SqlMvPartitionSourceBinding>,
        target: &SqlMvContentApplyTarget,
        control: &SqlCompileControl,
    ) -> Result<crate::planner::physical::required_repair_scope::RequiredRepairScope, SqlCompileError>
    {
        let (plan, claim) =
            crate::mv_refresh::first_refresh::private_aggregate::rewrite_extrema_repair_candidate(
                &self.logical_plan,
                layout,
                source,
                occurrence,
                sliced_to,
                target,
                &mut self.factory,
                &self.sealed_functions,
                self.decimal_overflow_policy,
                self.constant_policy,
                control,
            )?;
        self.root_semantics = Self::generated_root_semantics(&plan)?;
        self.logical_plan = plan;
        Ok(claim)
    }

    pub(crate) fn rewrite_private_scoped_sketch(
        &mut self,
        layout: &crate::planning::mv_aggregate_layout::SqlMvAggregateStateTableLayout,
        source: &crate::mv_refresh::first_refresh::private_aggregate::StateWindow,
        occurrence: SqlMvRelationOccurrenceId,
        sliced_to: Option<&crate::mv_refresh::first_refresh::SqlMvPartitionSourceBinding>,
        target: &SqlMvContentApplyTarget,
        control: &SqlCompileControl,
    ) -> Result<crate::planner::physical::required_repair_scope::RequiredRepairScope, SqlCompileError>
    {
        let (plan, claim) =
            crate::mv_refresh::first_refresh::private_aggregate::rewrite_sketch_repair_candidate(
                &self.logical_plan,
                layout,
                source,
                occurrence,
                sliced_to,
                target,
                &mut self.factory,
                &self.sealed_functions,
                self.decimal_overflow_policy,
                self.constant_policy,
                control,
            )?;
        self.root_semantics = Self::generated_root_semantics(&plan)?;
        self.logical_plan = plan;
        Ok(claim)
    }

    pub(crate) fn rewrite_private_scoped_bigint_average(
        &mut self,
        layout: &crate::planning::mv_aggregate_layout::SqlMvAggregateStateTableLayout,
        source: &crate::mv_refresh::first_refresh::private_aggregate::StateWindow,
        occurrence: SqlMvRelationOccurrenceId,
        sliced_to: Option<&crate::mv_refresh::first_refresh::SqlMvPartitionSourceBinding>,
        target: &SqlMvContentApplyTarget,
        control: &SqlCompileControl,
    ) -> Result<crate::planner::physical::required_repair_scope::RequiredRepairScope, SqlCompileError>
    {
        let (plan, claim) =
            crate::mv_refresh::first_refresh::private_aggregate::rewrite_bigint_average_repair_candidate(
                &self.logical_plan,
                layout,
                source,
                occurrence,
                sliced_to,
                target,
                &mut self.factory,
                &self.sealed_functions,
                self.decimal_overflow_policy,
                self.constant_policy,
                control,
            )?;
        self.root_semantics = Self::generated_root_semantics(&plan)?;
        self.logical_plan = plan;
        Ok(claim)
    }

    pub(crate) fn constant_policy(&self) -> novarocks_functions::ConstantValidation {
        self.constant_policy
    }
    pub(crate) fn decimal_overflow_policy(&self) -> novarocks_scalar_types::DecimalOverflowPolicy {
        self.decimal_overflow_policy
    }
}

/// Typed phase-one outcome. Analyze-only and logical-only requests terminate
/// here; every optimizer or distributed terminal returns one opaque handle.
#[expect(
    clippy::large_enum_variant,
    reason = "Both public outcomes carry similarly large per-query compiler snapshots; boxing only one adds an allocation and changes the API for a 288-byte size delta."
)]
pub enum SqlAnalyzeOutput {
    Complete(SqlCompileOutput),
    Pending(SqlAnalyzedQuery),
}

impl SqlAnalyzeOutput {
    pub fn into_complete(self) -> Result<SqlCompileOutput, SqlCompileError> {
        match self {
            Self::Complete(output) => Ok(output),
            Self::Pending(_) => Err(SqlCompileError::InvalidRequest(
                "SQL analysis requires a frozen statistics snapshot before optimization"
                    .to_string(),
            )),
        }
    }

    pub fn into_pending(self) -> Result<SqlAnalyzedQuery, SqlCompileError> {
        match self {
            Self::Pending(analyzed) => Ok(analyzed),
            Self::Complete(_) => Err(SqlCompileError::InvalidRequest(
                "SQL analysis already produced a terminal result".to_string(),
            )),
        }
    }
}

/// Immutable input for the no-catalog optimize/seal phase. The analyzed
/// handle is consumed so the same compiler state cannot be sealed twice.
pub struct SqlOptimizeRequest<'a> {
    analyzed: SqlAnalyzedQuery,
    statistics: &'a crate::planning::dml::DmlStatisticsSnapshot,
    workers: OptimizerWorkerCount,
    control: SqlCompileControl,
}

impl<'a> SqlOptimizeRequest<'a> {
    pub(crate) fn reader_filters(&self) -> Option<Vec<crate::analysis::TypedExpr>> {
        let access = &self.analyzed.factory.access;
        access
            .policy_applied()
            .then(|| access.reader_filters.clone())
    }
    pub(crate) fn semantic_settings(&self) -> &crate::sql_mode::SqlSemanticSettings {
        &self.analyzed.semantic_settings
    }

    pub fn constant_policy(&self) -> novarocks_functions::ConstantValidation {
        self.analyzed.constant_policy
    }

    pub fn decimal_overflow_policy(&self) -> novarocks_scalar_types::DecimalOverflowPolicy {
        self.analyzed.decimal_overflow_policy()
    }

    pub(crate) fn control(&self) -> &SqlCompileControl {
        &self.control
    }

    pub(crate) fn prepare_ctas(
        &mut self,
        aliases: Option<&[String]>,
        with_data: bool,
    ) -> Result<Vec<String>, SqlCompileError> {
        let analyzed = &mut self.analyzed;
        let names = analyzed.root_semantics.definition_column_names(aliases)?;
        if !with_data {
            use crate::planner::logical::{LogicalPlanKind, LogicalPlanNode};
            use crate::planner::payload::PlanValuesNode;
            // The original plan has already been bound and authorized. Preserve
            // its occurrence IDs and types, but optimize only the empty input.
            let columns = crate::planner::plan_output_columns(&analyzed.logical_plan)?;
            analyzed.logical_plan = LogicalPlanNode::new(
                LogicalPlanKind::Values(PlanValuesNode {
                    columns,
                    rows: Vec::new(),
                }),
                Vec::new(),
                None,
            );
            analyzed.mv_rewrite = mv_rewrite::SqlMvRewriteAnalysis::empty(analyzed.constant_policy);
            analyzed.change_stream = Default::default();
        }
        Ok(names)
    }

    pub fn new(
        analyzed: SqlAnalyzedQuery,
        statistics: &'a crate::planning::dml::DmlStatisticsSnapshot,
        workers: OptimizerWorkerCount,
        control: SqlCompileControl,
    ) -> Self {
        Self {
            analyzed,
            statistics,
            workers,
            control,
        }
    }
}

pub(crate) struct SqlAnalysisOutput {
    pub(crate) root_semantics: root_output::RootOutputSemantics,
    pub(crate) logical_plan: crate::planner::logical::LogicalPlanNode,
    pub(crate) factory: crate::column_id::ColumnRefFactory,
}

#[allow(
    dead_code,
    reason = "Optimizer metadata remains part of the compiler terminal until the lifecycle handoff consumes it."
)]
pub(crate) struct SqlOptimizedOutput {
    pub(crate) root_semantics: root_output::RootOutputSemantics,
    pub(crate) optimized_tree: crate::optimizer::OptimizedOperatorNode,
    pub(crate) function_catalog: Arc<dyn SqlFunctionCatalog>,
    pub(crate) sealed_functions: Arc<novarocks_functions::PureEngineFunctionCatalog>,
    pub(crate) statistics: SqlStatisticsPlan,
    pub(crate) change_stream: crate::planner::imv_rewrite::change_stream::ImvChangeStreamDescriptor,
    pub(crate) mv_rewrite_diagnostics: Vec<mv_rewrite::SqlMvRewriteDiagnostic>,
    /// A row filter or column mask took part in the statement.
    pub(crate) policy_applied: bool,
}

/// SQL-owned compiler facts. DTOs/bytes, lifecycle state and result
/// buffers are intentionally absent; application owns post-compile assembly.
///
/// The carrier is intentionally opaque outside SQL. Its public terminal
/// renders logical EXPLAIN lines; final-plan completion consumes optimized
/// facts inside SQL.
pub struct SqlCompileOutput {
    kind: SqlCompileOutputKind,
}

#[expect(
    clippy::large_enum_variant,
    reason = "The inline SQL plan payload avoids an allocation at the compiler handoff boundary."
)]
enum SqlCompileOutputKind {
    #[allow(
        dead_code,
        reason = "The opaque analysis terminal is retained for callers that stop before physical planning."
    )]
    Analysis(SqlAnalysisOutput),
    Logical(SqlAnalysisOutput),
    Optimized(SqlOptimizedOutput),
}

/// Immutable application facts for rendering one IMV refresh EXPLAIN result.
/// SQL consumes the opaque rewrite snapshot and keeps logical-plan ownership
/// internal; Core receives only the rendered lines.
pub struct SqlImvRefreshExplainContext<'a> {
    pub canonical_query: Box<novarocks_sql_parser::ast::Query>,
    pub imv_rewrite: SqlImvPlanningInput,
    pub current_catalog: Option<String>,
    pub current_database: String,
    pub optimizer_settings: SessionOptimizerSettings,
    pub environment: SqlPlanningEnvironment,
    pub catalog: &'a dyn SqlCatalogSnapshot,
    pub functions: &'a dyn SqlFunctionCatalog,

    pub sealed_functions: Arc<novarocks_functions::PureEngineFunctionCatalog>,
    pub constant_policy: novarocks_functions::ConstantValidation,
    pub control: SqlCompileControl,
    pub level: ExplainLevel,
}

/// Immutable input for SQL-owned MV query analysis. The application may copy
/// parsed syntax and its frozen catalog snapshot in, but receives only the
/// opaque analyzed-MV carrier back.
pub struct SqlMvRefreshAnalysisContext<'a> {
    pub query: Box<novarocks_sql_parser::ast::Query>,
    pub current_database: String,
    pub catalog: &'a dyn SqlCatalogSnapshot,
    pub functions: &'a dyn SqlFunctionCatalog,
    pub sealed_functions: Arc<novarocks_functions::PureEngineFunctionCatalog>,
    pub constant_policy: novarocks_functions::ConstantValidation,
    pub control: SqlCompileControl,
    /// Who reads the relations the definition names. It never supplies a value
    /// to an expression: definitions reject session-dependent expressions.
    pub subject: CheckSubject,
}

/// The original scan request, independent of physical binding reuse.
#[derive(Debug, Clone, Eq, PartialEq)]
pub struct SqlMvScanUse {
    pub binding: crate::binding::SqlTableBindingId,
    pub choice: crate::planning::catalog::SqlMvReadChoice,
}

/// The input of a policy is the protected occurrence in the same access list.
#[derive(Debug, Clone, Eq, PartialEq)]
pub enum SqlMvReadPurpose {
    Definition,
    RowFilter { input: usize },
    ColumnMask { input: usize, column: String },
}

/// One position in the MV authorization pass. The access record at the same
/// index supplies the exact subject, delegation, relation and required columns.
#[derive(Debug, Clone, Eq, PartialEq)]
pub struct SqlMvAccessOccurrence {
    /// Origin of the lookup itself, before entering a possible definer body.
    pub catalog_subject: CheckSubject,
    /// Connector origin for replaying the body of this view occurrence.
    pub definition_subject: CheckSubject,
    /// The enclosing view's index in this access list. An output policy
    /// belongs outside the body of the view it protects.
    pub parent_view: Option<usize>,
    /// For a view in the definition, its index in view_dependencies().
    pub definition_view: Option<usize>,
    pub purpose: SqlMvReadPurpose,
    pub source: Option<SqlMvScanUse>,
    /// Referenced columns matched before checking mask readability.
    pub matched_masks: novarocks_access_control::Names,
    pub row_filter: bool,
    pub column_mask: bool,
}

impl SqlMvAccessOccurrence {
    pub fn prevents_substitution(&self) -> bool {
        self.row_filter || self.column_mask || !self.matched_masks.is_empty()
    }
}

/// Reads and refresh eligibility for an already admitted MV definition.
#[derive(Debug, Clone, Default)]
pub struct SqlMvPolicyAnalysis {
    pub occurrences: Vec<SqlMvAccessOccurrence>,
    pub unknown_sources: Vec<crate::planning::mv::SqlMvUnknownSourceKind>,
    /// Hidden physical attributes read by a policy on this occurrence.
    pub physical_columns: Vec<(crate::binding::SqlTableBindingId, String)>,
    pub access: Box<[AccessRecord]>,
    /// Includes what the policies of this definition read.
    pub references: StatementReferences,
    pub bindings: Vec<crate::binding::SqlTableBindingId>,
    pub views: Vec<crate::planning::mv::SqlMvViewDependency>,
    pub unversioned: bool,
    pub non_deterministic: bool,
    pub simple_scan: bool,
}

pub fn analyze_mv_policy_input(
    context: SqlMvRefreshAnalysisContext<'_>,
) -> Result<SqlMvPolicyAnalysis, SqlCompileError> {
    context.control.check()?;
    let functions = context
        .functions
        .snapshot_with_execution(context.sealed_functions);
    Ok(crate::analyzer::analyze_mv_policies(
        &context.query,
        context.catalog.planner_table_provider(),
        &context.current_database,
        context.subject,
        functions.as_ref(),
        context.constant_policy,
        &context.control,
    )?)
}

/// A checked MV definition and the reads its authorization must cover.
#[derive(Debug)]
pub struct SqlMvDefinitionAnalysis {
    pub refresh_input: crate::planning::mv::SqlResolvedMvRefreshInput,
    pub access: Box<[AccessRecord]>,
    pub references: StatementReferences,
}

/// Analyze a prepared MV query without exposing analyzer nodes, CTE state, or
/// the column-id factory to application code.
pub fn analyze_mv_refresh_input(
    context: SqlMvRefreshAnalysisContext<'_>,
) -> Result<SqlMvDefinitionAnalysis, SqlCompileError> {
    let SqlMvRefreshAnalysisContext {
        query,
        current_database,
        catalog,
        functions,
        sealed_functions,
        constant_policy,
        control,
        subject,
    } = context;
    control.check()?;
    // Keep typed analysis/control failures intact at the compiler boundary.
    crate::sql_mode::validate_persisted_query_semantics(
        &query,
        &crate::sql_mode::SqlSemanticSettings::default(),
    )
    .map_err(SqlCompileError::Compilation)?;
    let scoped_functions = functions.snapshot_with_execution(sealed_functions);
    let functions = scoped_functions.as_ref();
    let mut admitted = crate::analyzer::analyze_mv_definition(
        &query,
        catalog.planner_table_provider(),
        &current_database,
        subject,
        functions,
        constant_policy,
        &control,
    )
    .map_err(SqlCompileError::from)?;
    let access = admitted.take_access().into();
    let references = admitted.take_references();
    let refresh_input =
        crate::planning::mv::SqlResolvedMvRefreshInput::from_admitted_definition_with_control(
            functions, admitted, &query, &control,
        )?;
    Ok(SqlMvDefinitionAnalysis {
        refresh_input,
        access,
        references,
    })
}

/// Compile and render an IMV refresh EXPLAIN request without exposing its
/// logical plan, rewrite trace, or column factory to application code.
pub fn compile_imv_refresh_explain_lines(
    context: SqlImvRefreshExplainContext<'_>,
) -> Result<Vec<String>, SqlCompileError> {
    let SqlImvRefreshExplainContext {
        canonical_query,
        imv_rewrite,
        current_catalog,
        current_database,
        optimizer_settings,
        environment,
        catalog,
        functions,

        sealed_functions,
        constant_policy,
        control,
        level,
    } = context;
    let query = *canonical_query;
    let request = imv_refresh_explain_request(
        query,
        &imv_rewrite,
        current_catalog,
        current_database,
        optimizer_settings,
        environment,
        catalog,
        functions,
        sealed_functions,
        constant_policy,
        control,
    );
    let explain_control = request.control().clone();
    let output = SqlCompiler::analyze(request)?.into_complete()?;
    output.into_explain_lines(level, true, &explain_control)
}

#[expect(
    clippy::too_many_arguments,
    reason = "The helper forwards each independently frozen explain input into the existing request contract without creating a second aggregate type."
)]
fn imv_refresh_explain_request<'a>(
    query: novarocks_sql_parser::ast::Query,
    imv_rewrite: &'a SqlImvPlanningInput,
    current_catalog: Option<String>,
    current_database: String,
    optimizer_settings: SessionOptimizerSettings,
    environment: SqlPlanningEnvironment,
    catalog: &'a dyn SqlCatalogSnapshot,
    functions: &'a dyn SqlFunctionCatalog,
    sealed_functions: Arc<novarocks_functions::PureEngineFunctionCatalog>,

    constant_policy: novarocks_functions::ConstantValidation,
    control: SqlCompileControl,
) -> SqlAnalyzeRequest<'a> {
    SqlAnalyzeRequest::new(
        SqlStatementInput::parsed_query(Box::new(query)),
        SqlCompileIntent::LogicalOnly,
        SqlSessionContext {
            sql_semantics: crate::sql_mode::SqlSemanticSettings::default(),
            current_catalog,
            current_database,
            optimizer_settings,
        },
        environment,
        catalog,
        functions,
        sealed_functions,
        None,
        constant_policy,
        control,
    )
    .with_analysis_purpose(QueryAnalysisPurpose::MaterializedViewDefinition)
    .with_imv_rewrite(imv_rewrite)
}

impl SqlCompileOutput {
    fn analysis(output: SqlAnalysisOutput) -> Self {
        Self {
            kind: SqlCompileOutputKind::Analysis(output),
        }
    }

    fn logical(output: SqlAnalysisOutput) -> Self {
        Self {
            kind: SqlCompileOutputKind::Logical(output),
        }
    }

    fn optimized(output: SqlOptimizedOutput) -> Self {
        Self {
            kind: SqlCompileOutputKind::Optimized(output),
        }
    }

    pub(crate) fn into_logical_output(self) -> Result<SqlAnalysisOutput, SqlCompileError> {
        match self.kind {
            SqlCompileOutputKind::Logical(output) => Ok(output),
            _ => Err(SqlCompileError::InvalidRequest(
                "SQL compilation did not produce logical SQL facts".to_string(),
            )),
        }
    }

    pub(crate) fn into_optimized_output(self) -> Result<SqlOptimizedOutput, SqlCompileError> {
        match self.kind {
            SqlCompileOutputKind::Optimized(output) => Ok(output),
            _ => Err(SqlCompileError::InvalidRequest(
                "SQL compilation did not produce optimized SQL facts".to_string(),
            )),
        }
    }

    #[cfg(test)]
    fn is_optimized(&self) -> bool {
        matches!(self.kind, SqlCompileOutputKind::Optimized(_))
    }

    /// Render an EXPLAIN result without exposing the compiler-private logical
    /// plan tree to application code.
    pub fn into_explain_lines(
        self,
        level: ExplainLevel,
        logical: bool,
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<Vec<String>, SqlCompileError> {
        let mut work = novarocks_scalar_types::CompileCheckpoints::try_new(
            control,
            novarocks_scalar_types::CompilePhase::LowerProgram,
        )?;
        let result = match self.kind {
            SqlCompileOutputKind::Logical(output) if logical => {
                work.step()?;
                work.flush()?;
                crate::explain::explain_plan_checked(&output.logical_plan, level, control)
            }
            _ => {
                work.step()?;
                Err(SqlCompileError::InvalidRequest(
                    "EXPLAIN intent produced unexpected SQL facts".to_string(),
                ))
            }
        };
        if matches!(
            &result,
            Err(SqlCompileError::Cancelled
                | SqlCompileError::DeadlineExceeded
                | SqlCompileError::ResourceExhausted)
        ) {
            return result;
        }
        work.finish()?;
        result
    }
}

/// A bounded data wait cycle that the planner cannot break with eligible
/// retained CTE branches. This is a SQL planning capability fact.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct StructuralWaitCycle {
    detail: Box<str>,
}

impl StructuralWaitCycle {
    pub(crate) fn new(detail: String) -> Self {
        Self {
            detail: detail.into_boxed_str(),
        }
    }
}

impl std::fmt::Display for StructuralWaitCycle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.detail)
    }
}
impl std::error::Error for StructuralWaitCycle {}
impl novarocks_failure_types::FailureProjection for StructuralWaitCycle {
    fn failure_fact(&self) -> novarocks_failure_types::FailureFact {
        novarocks_failure_types::FailureFact::new(
            novarocks_failure_types::FailureClass::Unsupported,
            novarocks_failure_types::sql_reason::STRUCTURAL_WAIT_CYCLE,
        )
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum SqlCompileError {
    Cancelled,
    DeadlineExceeded,
    ResourceExhausted,
    InvalidRequest(String),
    Analyze(AnalyzeError),
    Compilation(String),
    CompilationSource(novarocks_failure_types::SharedFailureCause),
}

impl From<String> for SqlCompileError {
    fn from(error: String) -> Self {
        Self::Compilation(error)
    }
}

impl From<novarocks_functions::FunctionBindingError> for SqlCompileError {
    fn from(error: novarocks_functions::FunctionBindingError) -> Self {
        match error {
            novarocks_functions::FunctionBindingError::Control(error) => error.into(),
            error @ novarocks_functions::FunctionBindingError::InvalidArguments(_) => {
                Self::Analyze(AnalyzeError::function_binding(error))
            }
            error @ novarocks_functions::FunctionBindingError::UnavailableImplementation(_) => {
                Self::Analyze(AnalyzeError::function_binding(error))
            }
            error @ (novarocks_functions::FunctionBindingError::ValueType(_)
            | novarocks_functions::FunctionBindingError::Constant(_)) => {
                Self::CompilationSource(novarocks_failure_types::SharedFailureCause::new(error))
            }
            other => {
                Self::CompilationSource(novarocks_failure_types::SharedFailureCause::new(other))
            }
        }
    }
}

impl From<novarocks_functions::ConstantError> for SqlCompileError {
    fn from(error: novarocks_functions::ConstantError) -> Self {
        match error {
            novarocks_functions::ConstantError::Control(error) => error.into(),
            error => {
                Self::CompilationSource(novarocks_failure_types::SharedFailureCause::new(error))
            }
        }
    }
}

impl From<novarocks_scalar_types::CompileControlError> for SqlCompileError {
    fn from(error: novarocks_scalar_types::CompileControlError) -> Self {
        SqlCompileControl::compile_error(error)
    }
}

impl From<AnalyzeError> for SqlCompileError {
    fn from(error: AnalyzeError) -> Self {
        match error.control_error() {
            Some(error) => SqlCompileControl::compile_error(error),
            None => Self::Analyze(error),
        }
    }
}

impl std::fmt::Display for SqlCompileError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Cancelled => f.write_str("SQL compilation was cancelled"),
            Self::DeadlineExceeded => f.write_str("SQL compilation deadline exceeded"),
            Self::ResourceExhausted => f.write_str("SQL compilation resource budget was exhausted"),
            Self::InvalidRequest(error) | Self::Compilation(error) => f.write_str(error),
            Self::Analyze(error) => error.fmt(f),
            Self::CompilationSource(source) => source.fmt(f),
        }
    }
}

impl SqlCompileError {
    pub fn access(
        error: novarocks_access_control::AccessError,
        span: novarocks_sql_parser::Span,
    ) -> Self {
        use novarocks_access_control::AccessError;
        match error {
            AccessError::Denied(_) => {
                AnalyzeError::permission_denied(error.to_string(), span).into()
            }
            AccessError::NotSupported(reason) => {
                AnalyzeError::unsupported_query_shape(reason, span).into()
            }
            AccessError::SourceUnavailable(reason) => Self::Compilation(reason),
        }
    }

    pub fn source_failure(&self) -> Option<&novarocks_failure_types::SharedFailureCause> {
        match self {
            Self::CompilationSource(source) => Some(source),
            Self::Analyze(error) => error.source_failure(),
            _ => None,
        }
    }
}
impl std::error::Error for SqlCompileError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::CompilationSource(source) => Some(source),
            Self::Analyze(error) => Some(error),
            _ => None,
        }
    }
}

/// The canonical two-phase SQL compiler. Catalog materialization belongs only
/// to [`SqlCompiler::analyze`]; optimization and plan sealing belong only to
/// [`SqlCompiler::optimize`] after the application freezes statistics.
pub struct SqlCompiler;

pub use crate::explain::completed::{
    ExplainRenderBudget, SqlCompletedExplainProfile, SqlExplainFilterApplication,
    SqlExplainFragmentMetrics, SqlExplainLaneInput, SqlExplainMergeTask, SqlExplainNodeKey,
    SqlExplainObservation, SqlExplainOperatorMetrics, SqlExplainScanFilter, SqlExplainScanSupply,
    SqlExplainScanWait, SqlExplainUnavailableReason, render_completed_plan,
};
pub use crate::explain::completed_tree::{
    render_completed_plan_tree, render_completed_plan_tree_with_display,
};
pub use catalog_qualification::{
    CatalogQualification, CatalogQualifications, quoted_metadata_catalog_candidate,
};
#[cfg(test)]
pub(crate) use catalog_qualification::{
    iceberg_metadata_qualifications_for_test, resolve_quoted_iceberg_metadata_for_test,
};
pub use completion_catalog::{quoted_metadata_catalogs, quoted_metadata_catalogs_for_view};
pub use completion_driver::SqlFinalPlanCompileRequest;
pub(crate) use completion_driver::{
    FinalizedConnectorRead, FinalizedConnectorReadSet, collect_connector_inputs,
    collect_connector_needs,
};
use completion_driver::{
    SqlCatalogCompletionState, SqlConnectorReadCompletionState, SqlPostAnalysisState,
    SqlStatisticsCompletionState, resume_catalog, resume_connector_read, resume_materialized_view,
    resume_statistics,
};
pub(crate) use system_table_completion::install as install_system_table_snapshots;

pub(crate) fn admit_owned_function_catalog(
    functions: Arc<dyn SqlFunctionCatalog>,
    installed: &Arc<novarocks_functions::PureEngineFunctionCatalog>,
) -> Arc<dyn SqlFunctionCatalog> {
    if functions
        .execution_seal()
        .is_some_and(|actual| Arc::ptr_eq(actual, installed))
    {
        return functions;
    }
    scalar_presence_catalog::scope_execution(functions, Arc::clone(installed))
}

/// The bound statement owns the exact expressions and declarations produced
/// by analysis. No catalog borrow, planner or policy provider crosses the wait.
pub struct SqlBoundQuery {
    body: BoundBody,
    factory: crate::column_id::ColumnRefFactory,
    intent: SqlCompileIntent,
    session: SqlSessionContext,
    environment: SqlPlanningEnvironment,
    functions: Option<Arc<dyn SqlFunctionCatalog>>,
    sealed_functions: Arc<novarocks_functions::PureEngineFunctionCatalog>,
    constant_policy: novarocks_functions::ConstantValidation,
    control: SqlCompileControl,
    consumer_requires_semantic_snapshot: bool,
    decimal_overflow_policy: novarocks_scalar_types::DecimalOverflowPolicy,
    reads_ordinary_table: bool,
    policy_applied: bool,
}

enum BoundBody {
    Query(
        Box<(
            crate::analysis::ResolvedQuery,
            crate::analysis::cte::CTERegistry,
            novarocks_sql_parser::Span,
        )>,
    ),
    Logical(
        Box<(
            crate::planner::logical::LogicalPlanNode,
            root_output::RootOutputSemantics,
        )>,
    ),
}

impl SqlBoundQuery {
    pub fn take_relation_access(&mut self) -> Vec<AccessRecord> {
        self.factory.access.take()
    }

    /// What the bound statement names. Publish it only after its access has
    /// been checked.
    pub fn references(&self) -> &StatementReferences {
        &self.factory.access.references
    }

    /// Whether binding met a table scan that workers execute, directly or
    /// inside a view, a CTE or a subquery. System and metadata relations alone
    /// answer `false`.
    pub fn policy_applied(&self) -> bool {
        self.policy_applied
    }

    pub fn reads_ordinary_table(&self) -> bool {
        self.reads_ordinary_table
    }

    pub fn plan(self) -> Result<SqlAnalyzedQuery, SqlCompileError> {
        SqlCompiler::plan_bound(self, None, None, None)?.into_pending()
    }

    pub fn explain(self, level: ExplainLevel) -> Result<Vec<String>, SqlCompileError> {
        let control = self.control.clone();
        SqlCompiler::plan_bound(self, None, None, None)?
            .into_complete()?
            .into_explain_lines(level, true, &control)
    }
}

impl SqlCompiler {
    pub fn analyze(request: SqlAnalyzeRequest<'_>) -> Result<SqlAnalyzeOutput, SqlCompileError> {
        let (catalog, mv_rewrite, imv_rewrite) =
            (request.catalog, request.mv_rewrite, request.imv_rewrite);
        let bound = Self::bind_query(request)?.ok_or_else(|| {
            SqlCompileError::InvalidRequest(
                "Original table arguments are required before analysis can publish a plan".into(),
            )
        })?;
        Self::plan_bound(bound, catalog, mv_rewrite, imv_rewrite)
    }

    /// A captured write has already resolved its catalog. Evaluate table
    /// arguments on its original CPU turn before producing a logical plan.
    pub(crate) fn analyze_with_table_arguments<'a>(
        request: impl Fn() -> SqlAnalyzeRequest<'a>,
        evaluate: impl FnOnce(
            Box<[RelationArgumentNeed]>,
        ) -> Result<Box<[RelationArgumentFact]>, SqlCompileError>,
    ) -> Result<SqlAnalyzeOutput, SqlCompileError> {
        use relation_arguments::RelationArgumentPass;
        let original = request();
        let catalog = original.catalog;
        let mut first = original;
        let control = first.control.clone();
        let pass = RelationArgumentPass::request(Arc::clone(&first.sealed_functions), 0);
        first.relation_arguments = Some(&pass);
        let bound = match Self::bind_query(first)? {
            Some(bound) => bound,
            None => {
                let (occurrences, _) = pass.into_requests();
                let facts = evaluate(RelationArgumentPass::needs(&occurrences))?;
                let resume = RelationArgumentPass::resume(occurrences, facts, &control)?;
                let mut next = request();
                next.relation_arguments = Some(&resume);
                let bound = Self::bind_query(next)?.ok_or_else(|| {
                    SqlCompileError::InvalidRequest(
                        "Write source still needs table arguments".into(),
                    )
                })?;
                resume.check_consumed()?;
                bound
            }
        };
        Self::plan_bound(bound, catalog, None, None)
    }

    fn bind_query(
        mut request: SqlAnalyzeRequest<'_>,
    ) -> Result<Option<SqlBoundQuery>, SqlCompileError> {
        request.check_control()?;
        request.freeze_scalar_presence_scope();
        let (body, factory, consumer_requires_semantic_snapshot, decimal_overflow_policy) =
            match &request.statement.kind {
                SqlStatementInputKind::LogicalPlan {
                    plan,
                    factory,
                    root_semantics,
                } => (
                    BoundBody::Logical(Box::new((plan.clone(), root_semantics.clone()))),
                    factory.clone(),
                    !request
                        .session
                        .sql_semantics
                        .has_default_computation_semantics(),
                    request
                        .session
                        .sql_semantics
                        .sql_mode()
                        .decimal_overflow_policy(),
                ),
                _ => {
                    let query = parse_query(&request.statement)?;
                    let catalog = request
                        .catalog
                        .ok_or_else(|| {
                            SqlCompileError::InvalidRequest(
                                "SQL analysis requires a catalog snapshot".to_string(),
                            )
                        })?
                        .planner_table_provider();
                    let functions = request.function_catalog().ok_or_else(|| {
                        SqlCompileError::InvalidRequest(
                            "SQL analysis requires a function catalog".to_string(),
                        )
                    })?;
                    let (resolved, ctes, factory) =
                        crate::analyzer::analyze_with_write_assignments_and_sql_semantics(
                            &query,
                            catalog,
                            &request.session.current_database,
                            functions,
                            &request.session.sql_semantics,
                            request.constant_policy,
                            &request.control,
                            match &request.statement.kind {
                                SqlStatementInputKind::MaterializedValuesQuery {
                                    source, ..
                                } => Some(source),
                                _ => None,
                            },
                            request.write_assignments.as_deref(),
                            request.statement.root_session_admitted(),
                            match &request.statement.kind {
                                SqlStatementInputKind::StatementSystemRelationQuery {
                                    source,
                                    ..
                                } => Some(source),
                                _ => None,
                            },
                            request.statement.prepared_parameters.as_deref(),
                            request.relation_arguments,
                            request.analysis_purpose,
                            request.root_use,
                        )
                        .map_err(SqlCompileError::from)?;
                    request.check_control()?;

                    if request
                        .relation_arguments
                        .is_some_and(relation_arguments::RelationArgumentPass::has_requests)
                    {
                        return Ok(None);
                    }
                    let query_semantics;
                    let effective = if request.statement.root_session_admitted() {
                        &request.session.sql_semantics
                    } else {
                        query_semantics = crate::sql_mode::query_sql_semantics(
                            &request.session.sql_semantics,
                            &query,
                        )
                        .map_err(SqlCompileError::from)?;
                        &query_semantics
                    };
                    let consumer_requires_semantic_snapshot =
                        !effective.has_default_computation_semantics();
                    (
                        BoundBody::Query(Box::new((resolved, ctes, query.span))),
                        factory,
                        consumer_requires_semantic_snapshot,
                        effective.sql_mode().decimal_overflow_policy(),
                    )
                }
            };
        request.check_control()?;

        Ok(Some(SqlBoundQuery {
            reads_ordinary_table: factory.access.reads_ordinary_table(),
            policy_applied: factory.access.policy_applied(),
            body,
            factory,
            intent: request.intent,
            session: request.session,
            environment: request.environment,
            functions: request.owned_functions,
            sealed_functions: request.sealed_functions,
            constant_policy: request.constant_policy,
            control: request.control,
            consumer_requires_semantic_snapshot,
            decimal_overflow_policy,
        }))
    }

    fn plan_bound(
        request: SqlBoundQuery,
        catalog: Option<&dyn SqlCatalogSnapshot>,
        mv_rewrite: Option<&MvRewriteDefinitionIndex>,
        imv_rewrite: Option<&SqlImvPlanningInput>,
    ) -> Result<SqlAnalyzeOutput, SqlCompileError> {
        request.control.check()?;
        let mut factory = request.factory;
        let decimal_overflow_policy = request.decimal_overflow_policy;
        let consumer_requires_semantic_snapshot = request.consumer_requires_semantic_snapshot;
        let (mut logical_plan, mut root_semantics, logical_input) = match request.body {
            BoundBody::Logical(input) => {
                let (plan, root) = *input;
                (plan, root, true)
            }
            BoundBody::Query(input) => {
                let (resolved, ctes, span) = *input;
                let analyzed_fields = resolved.output_columns.clone();
                let logical_plan = crate::planner::plan_query(
                    resolved,
                    ctes,
                    &request.session.optimizer_settings,
                    &mut factory,
                    &request.control,
                )?;
                let root_semantics = root_output::RootOutputSemantics::bind_analyzed(
                    &analyzed_fields,
                    &crate::planner::plan_output_columns(&logical_plan)?,
                    &factory,
                )?
                .with_analysis_span(span);
                (logical_plan, root_semantics, false)
            }
        };
        request.control.check()?;
        if matches!(request.intent, SqlCompileIntent::AnalyzeOnly) {
            return Ok(SqlAnalyzeOutput::Complete(SqlCompileOutput::analysis(
                SqlAnalysisOutput {
                    logical_plan,
                    factory,
                    root_semantics,
                },
            )));
        }
        if matches!(request.intent, SqlCompileIntent::LogicalOnly) && imv_rewrite.is_none() {
            return Ok(SqlAnalyzeOutput::Complete(SqlCompileOutput::logical(
                SqlAnalysisOutput {
                    logical_plan,
                    factory,
                    root_semantics,
                },
            )));
        }
        let settings = request.session.optimizer_settings.clone();
        if !matches!(request.intent, SqlCompileIntent::LogicalOnly)
            && (!logical_input
                || !matches!(request.environment, SqlPlanningEnvironment::NotApplicable))
        {
            validate_planning_environment(request.environment)?;
        }
        let mut change_stream = if logical_input {
            {
                crate::planner::imv_rewrite::change_stream::build_change_stream_descriptor(
                    &logical_plan,
                )
            }
        } else {
            Default::default()
        };
        if let Some(input) = imv_rewrite {
            if !matches!(
                request.intent,
                SqlCompileIntent::ChangeStreamWrite
                    | SqlCompileIntent::Explain { analyze: false, .. }
                    | SqlCompileIntent::LogicalOnly
            ) {
                return Err(SqlCompileError::InvalidRequest(
                    "incremental MV rewrite requires ChangeStreamWrite, LogicalOnly, or non-analyze EXPLAIN intent"
                        .to_string(),
                ));
            }
            let factory_cell = std::rc::Rc::new(std::cell::RefCell::new(factory));
            let outcome = crate::planner::imv_rewrite::entrypoint::run_imv_rewrite(
                crate::planner::imv_rewrite::entrypoint::ImvRewriteInput {
                    plan:
                        crate::planner::imv_rewrite::entrypoint::normalize_imv_rewrite_root_project(
                            logical_plan,
                        ),
                    snapshot: Arc::clone(input.snapshot()),
                    target_read: input.target_read,
                    disabled_rules: settings.disabled_rules.clone(),
                    decimal_overflow_policy,
                    constant_policy: request.constant_policy,
                    control: &request.control,
                    column_ref_factory: std::rc::Rc::clone(&factory_cell),
                    #[cfg(not(test))]
                    function_catalog: request
                        .functions
                        .as_deref()
                        .ok_or_else(|| {
                            SqlCompileError::InvalidRequest(
                                "IMV rewrite requires a function catalog".to_string(),
                            )
                        })?
                        .snapshot(),
                },
                request.control.rule_statistics_observer().map(Arc::as_ref),
            )?;
            validate_imv_rewrite_outcome(input, &outcome)?;
            logical_plan = outcome.plan;
            change_stream = outcome.annotation.change_stream;
            root_semantics = root_semantics.imv_output(
                &crate::planner::plan_output_columns(&logical_plan)?,
                input.snapshot(),
            )?;
            factory = std::rc::Rc::try_unwrap(factory_cell)
                .map_err(|_| {
                    SqlCompileError::Compilation(
                        "IMV rewrite leaked ColumnRefFactory references".to_string(),
                    )
                })?
                .into_inner();
            request.control.check()?;
        }
        if matches!(request.intent, SqlCompileIntent::LogicalOnly) {
            return Ok(SqlAnalyzeOutput::Complete(SqlCompileOutput::logical(
                SqlAnalysisOutput {
                    logical_plan,
                    factory,
                    root_semantics,
                },
            )));
        }

        let function_catalog = request
            .functions
            .as_deref()
            .ok_or_else(|| {
                SqlCompileError::InvalidRequest(
                    "SQL optimization requires an immutable function catalog".to_string(),
                )
            })?
            .snapshot();

        let mv_rewrite = if let Some(definitions) = mv_rewrite {
            let catalog = catalog
                .ok_or_else(|| {
                    SqlCompileError::InvalidRequest(
                        "MV rewrite analysis requires a catalog snapshot".to_string(),
                    )
                })?
                .planner_table_provider();
            mv_rewrite::analyze_candidates(
                definitions,
                catalog,
                &logical_plan,
                &factory,
                &function_catalog,
                &mv_rewrite::SqlMvCandidateNormalization {
                    settings: settings.clone(),
                    decimal_overflow_policy,
                    sealed_functions: Arc::clone(&request.sealed_functions),
                },
                request.constant_policy,
                &request.control,
                consumer_requires_semantic_snapshot,
            )?
        } else {
            mv_rewrite::SqlMvRewriteAnalysis::empty(request.constant_policy)
        };
        request.control.check()?;

        Ok(SqlAnalyzeOutput::Pending(SqlAnalyzedQuery {
            root_semantics,
            logical_plan,
            factory,
            intent: request.intent,
            settings,
            semantic_settings: request.session.sql_semantics.clone(),
            decimal_overflow_policy,
            change_stream,
            mv_rewrite,
            function_catalog,
            constant_policy: request.constant_policy,
            sealed_functions: request.sealed_functions,
        }))
    }

    pub fn optimize(request: SqlOptimizeRequest<'_>) -> Result<SqlCompileOutput, SqlCompileError> {
        let SqlAnalyzedQuery {
            root_semantics,
            logical_plan,
            factory,
            intent,
            settings,
            semantic_settings: _,
            decimal_overflow_policy,
            change_stream,
            mv_rewrite,
            function_catalog,

            sealed_functions,
            constant_policy,
        } = request.analyzed;
        let policy_applied = factory.access.policy_applied();
        let workers = request.workers;
        let control = request.control;
        control.check()?;
        let mut scalar_arena =
            crate::optimizer::scalar::ScalarArena::with_constant_policy(constant_policy);
        let mut optimizer_expr = crate::planner::optimizer_bridge::logical::try_to_optimizer_expr(
            &logical_plan,
            &mut scalar_arena,
            &control,
        )?;
        let mut statistics = collect_statistics(request.statistics, &mut optimizer_expr)?;
        control.check()?;
        let (mv_rewrite, factory) = mv_rewrite::attach_candidate_statistics(
            mv_rewrite,
            request.statistics,
            &mut statistics,
            factory,
        )?;
        let mv_rewrite::SqlMvRewritePreparation {
            candidates: mv_candidates,
            diagnostics: mv_rewrite_diagnostics,
            constant_policy: mv_constant_policy,
        } = mv_rewrite;
        if mv_constant_policy != constant_policy {
            return Err(SqlCompileError::InvalidRequest(
                "MV constant policy differs from its analyzed request".into(),
            ));
        }
        control.check()?;
        let root_distribution = match &intent {
            SqlCompileIntent::IcebergWrite { root_distribution } => {
                resolve_root_distribution_requirement(&logical_plan, root_distribution)?
            }
            SqlCompileIntent::ChangeStreamWrite
                if matches!(
                    logical_plan.kind,
                    crate::planner::logical::LogicalPlanKind::ContentApply(_)
                ) =>
            {
                // The content owner publishes its independent summary through
                // the same fragment as the change-stream router.
                Some(crate::optimizer::property::DistributionSpec::Any)
            }
            SqlCompileIntent::Query
                if matches!(
                    &logical_plan.kind,
                    crate::planner::logical::LogicalPlanKind::ContentApply(spec) if spec.verify_only
                ) =>
            {
                // The later singleton root receives strict Task summaries.
                // Keep the exact target probes partitioned here.
                Some(crate::optimizer::property::DistributionSpec::Any)
            }
            _ => None,
        };
        let optimized_tree = match root_distribution {
            Some(root_distribution) => crate::optimizer::optimize_with_root_distribution(
                optimizer_expr,
                scalar_arena,
                &statistics.snapshot,
                factory,
                root_distribution,
                crate::optimizer::OptimizerEnvironment::new(
                    &settings,
                    workers,
                    Arc::clone(&function_catalog),
                    Arc::clone(&sealed_functions),
                    decimal_overflow_policy,
                    &control,
                )
                .with_statement_services(&control),
            ),
            None => crate::optimizer::optimize(
                optimizer_expr,
                scalar_arena,
                &statistics.snapshot,
                factory,
                mv_candidates,
                crate::optimizer::OptimizerEnvironment::new(
                    &settings,
                    workers,
                    Arc::clone(&function_catalog),
                    Arc::clone(&sealed_functions),
                    decimal_overflow_policy,
                    &control,
                )
                .with_statement_services(&control),
            ),
        }?;
        control.check()?;

        root_semantics
            .domains(&optimized_tree.output_columns)
            .map_err(SqlCompileError::Compilation)?;
        Ok(SqlCompileOutput::optimized(SqlOptimizedOutput {
            root_semantics,
            optimized_tree,
            function_catalog,
            sealed_functions,
            statistics,
            change_stream,
            mv_rewrite_diagnostics,
            policy_applied,
        }))
    }
}

fn parse_query(
    statement: &SqlStatementInput,
) -> Result<novarocks_sql_parser::ast::Query, SqlCompileError> {
    match &statement.kind {
        SqlStatementInputKind::ParsedQuery(query)
        | SqlStatementInputKind::AdmittedSessionQuery(query)
        | SqlStatementInputKind::MaterializedValuesQuery { query, .. }
        | SqlStatementInputKind::StatementSystemRelationQuery { query, .. } => {
            if let Some(parameters) = &statement.prepared_parameters {
                parameters.complete_query((**query).clone())
            } else {
                Ok((**query).clone())
            }
        }
        SqlStatementInputKind::LogicalPlan { .. } => Err(SqlCompileError::InvalidRequest(
            "logical SQL compiler input must bypass parsing".to_string(),
        )),
    }
}

pub(crate) fn validate_imv_rewrite_outcome(
    input: &SqlImvPlanningInput,
    outcome: &crate::planner::imv_rewrite::entrypoint::ImvRewriteOutcome,
) -> Result<(), SqlCompileError> {
    let target = input.snapshot().target.fqn();
    let rule_changed = |rule_name: &str| {
        outcome.trace.events().iter().any(|event| {
            matches!(
                event,
                crate::optimizer::rewrite::trace::RewriteTraceEvent::RuleChanged { rule, .. }
                    if *rule == rule_name
            )
        })
    };
    if input.validation == SqlImvRewriteValidation::JoinAggregate
        && !rule_changed("RewriteJoinDelta")
    {
        return Err(SqlCompileError::Compilation(format!(
            "iceberg join aggregate MV {target} incremental refresh rewrite did not apply RewriteJoinDelta"
        )));
    }
    if input.validation == SqlImvRewriteValidation::BranchUnionAggregate
        && !rule_changed("RewriteBranchUnion")
    {
        return Err(SqlCompileError::Compilation(format!(
            "iceberg branch UNION ALL aggregate MV {target} incremental refresh rewrite did not apply RewriteBranchUnion"
        )));
    }
    if input.validation != SqlImvRewriteValidation::None
        && input.validation != SqlImvRewriteValidation::BranchUnionAggregate
        && !rule_changed("RewriteAggregateState")
    {
        let label = match input.validation {
            SqlImvRewriteValidation::JoinAggregate => "join aggregate",
            _ => "aggregate",
        };
        return Err(SqlCompileError::Compilation(format!(
            "iceberg {label} MV {target} incremental refresh rewrite did not apply RewriteAggregateState"
        )));
    }
    if input.validation != SqlImvRewriteValidation::None
        && !outcome.annotation.change_stream.has_aggregate()
    {
        let label = match input.validation {
            SqlImvRewriteValidation::JoinAggregate => "join aggregate",
            SqlImvRewriteValidation::BranchUnionAggregate => "branch UNION ALL aggregate",
            _ => "aggregate",
        };
        return Err(SqlCompileError::Compilation(format!(
            "iceberg {label} MV {target} incremental refresh rewrite plan does not contain aggregate state change stream"
        )));
    }
    Ok(())
}

fn resolve_root_distribution_requirement(
    logical_plan: &crate::planner::logical::LogicalPlanNode,
    requirement: &RootDistributionRequirement,
) -> Result<Option<crate::optimizer::property::DistributionSpec>, SqlCompileError> {
    let output_columns =
        crate::planner::plan_output_columns(logical_plan).map_err(SqlCompileError::Compilation)?;
    let column = match requirement {
        // A writer consumes the distributed source directly. Falling back to
        // the query default would gather rows before the TableWriter.
        RootDistributionRequirement::Any => {
            return Ok(Some(crate::optimizer::property::DistributionSpec::Any));
        }
        RootDistributionRequirement::ShuffleOutputOrdinal(index) => {
            output_columns.get(*index).ok_or_else(|| {
                SqlCompileError::InvalidRequest(format!(
                    "cannot derive Iceberg write root shuffle: output column index {index} out of range ({} columns)",
                    output_columns.len()
                ))
            })?
        }
        RootDistributionRequirement::ShuffleOutputName(name) => {
            let mut matches = output_columns.iter().filter(|column| column.name == *name);
            let column = matches.next().ok_or_else(|| {
                SqlCompileError::InvalidRequest(format!(
                    "cannot derive Iceberg write root shuffle: output column '{name}' not found"
                ))
            })?;
            if matches.next().is_some() {
                return Err(SqlCompileError::InvalidRequest(format!(
                    "cannot derive Iceberg write root shuffle: output column '{name}' is ambiguous"
                )));
            }
            column
        }
    };
    if column.column_id == crate::column_id::ColumnId::UNSET {
        return Err(SqlCompileError::InvalidRequest(format!(
            "cannot derive Iceberg write root shuffle: output column '{}' has no ColumnId",
            column.name
        )));
    }
    Ok(Some(
        crate::optimizer::property::DistributionSpec::shuffle_agg([column.column_id]),
    ))
}

fn collect_statistics(
    snapshot: &dyn SqlStatisticsSnapshot,
    expr: &mut crate::optimizer::opt_expr::OptExpr,
) -> Result<SqlStatisticsPlan, SqlCompileError> {
    fn walk(
        snapshot: &dyn SqlStatisticsSnapshot,
        expr: &mut crate::optimizer::opt_expr::OptExpr,
        plan: &mut SqlStatisticsPlan,
    ) -> Result<(), SqlCompileError> {
        if let crate::optimizer::operator::Operator::LogicalScan(scan) = &mut expr.op {
            let crate::planner::table::ScanSource::Sql(source) = &scan.table.source;
            let stats_ref = crate::optimizer::stats_input::StatsRef::new(plan.next_stats_ref);
            plan.next_stats_ref += 1;
            scan.stats_ref = Some(stats_ref);
            let (label, stats) = if matches!(
                source.kind,
                crate::planner::table::SqlScanKind::TableFunction
                    | crate::planner::table::SqlScanKind::TableChanges { .. }
            ) {
                use crate::optimizer::stats_input::{BaseTableStatistics, StatsMissingReason};
                let label = if matches!(
                    source.kind,
                    crate::planner::table::SqlScanKind::TableFunction
                ) {
                    format!("{}.system.query", source.table.catalog)
                } else {
                    format!(
                        "{}.system.table_changes({}.{})",
                        source.table.catalog, source.table.namespace, source.table.table
                    )
                };
                (
                    label,
                    BaseTableStatistics::missing(
                        if matches!(
                            source.kind,
                            crate::planner::table::SqlScanKind::TableFunction
                        ) {
                            StatsMissingReason::NotRequested
                        } else {
                            StatsMissingReason::TableChangesStatisticsUnavailable
                        },
                    ),
                )
            } else {
                let stats = snapshot.collect_table_statistics(&scan.database, &scan.table)?;
                if let Some(volume) = snapshot.scan_volume(&scan.table) {
                    plan.snapshot.set_file_bytes(stats_ref, volume.bytes);
                }
                stats
            };
            plan.snapshot.insert(stats_ref, label, stats);
        }
        for child in &mut expr.children {
            walk(snapshot, child, plan)?;
        }
        Ok(())
    }

    let mut plan = SqlStatisticsPlan::empty();
    walk(snapshot, expr, &mut plan)?;
    Ok(plan)
}

fn validate_planning_environment(
    environment: SqlPlanningEnvironment,
) -> Result<(), SqlCompileError> {
    match environment {
        SqlPlanningEnvironment::Distributed => Ok(()),
        SqlPlanningEnvironment::NotApplicable => Err(SqlCompileError::InvalidRequest(
            "distributed SQL compilation requires a distributed planning environment".to_string(),
        )),
    }
}

#[cfg(test)]
pub(crate) fn test_query(sql: &str) -> Box<novarocks_sql_parser::ast::Query> {
    Box::new(novarocks_sql_parser::parser::parse_query(sql).expect("test query parses"))
}

#[cfg(test)]
mod tests {
    mod projection_demand;

    #[test]
    fn binding_failure_preserves_its_domain_source_without_text_reclassification() {
        use novarocks_failure_types::{FailureClass, FailureProjection, domain};
        let original = novarocks_functions::FunctionBindingError::InvalidBinding(
            "ResourceExhausted: cancelled S3 403".into(),
        );
        let super::SqlCompileError::CompilationSource(source) =
            super::SqlCompileError::from(original.clone())
        else {
            panic!("binding failure must retain its actual domain source");
        };
        assert_eq!(
            source.downcast_ref::<novarocks_functions::FunctionBindingError>(),
            Some(&original)
        );
        assert_eq!(source.failure_fact().class(), FailureClass::Invariant);
        assert_eq!(
            source.failure_fact().reason().domain(),
            domain::FUNCTION_BINDING.get()
        );
        assert_eq!(source.failure_fact().reason().code(), 10);
        assert_eq!(
            super::SqlCompileError::from(novarocks_functions::FunctionBindingError::Control(
                novarocks_scalar_types::CompileControlError::Cancelled
            )),
            super::SqlCompileError::Cancelled
        );
    }

    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::{Arc, LazyLock};
    use std::time::{Duration, Instant};

    use super::*;

    struct Catalog;
    impl crate::catalog::PlannerTableProvider for Catalog {
        fn resolve_table_for_analysis(
            &self,
            _catalog: Option<&str>,
            _database: &str,
            _table: &str,
        ) -> Result<crate::catalog::ResolvedAnalyzerTable, String> {
            Err("control tests must not resolve a table".to_string())
        }
    }
    impl SqlCatalogSnapshot for Catalog {
        fn planner_table_provider(&self) -> &dyn crate::catalog::PlannerTableProvider {
            self
        }
    }
    #[derive(Debug)]
    struct Functions;
    impl SqlFunctionCatalog for Functions {
        fn snapshot(&self) -> Arc<dyn SqlFunctionCatalog> {
            Arc::new(Self)
        }

        fn resolve_scalar_signature(
            &self,
            _name: &str,
            _arg_types: &[arrow::datatypes::DataType],
            _control: &dyn novarocks_scalar_types::PureCompileControl,
        ) -> Result<crate::functions::ResolvedScalarFunction, crate::functions::ResolveError>
        {
            Err(crate::functions::ResolveError::UnknownFunction)
        }

        fn contains_aggregate(&self, _name: &str) -> bool {
            false
        }

        fn resolve_aggregate_signature(
            &self,
            _name: &str,
            _arg_types: &[arrow::datatypes::DataType],
            _control: &dyn novarocks_scalar_types::PureCompileControl,
        ) -> Result<novarocks_functions::ResolvedAggregateSignature, crate::functions::ResolveError>
        {
            Err(crate::functions::ResolveError::UnknownFunction)
        }

        fn resolve_aggregate_trusted(
            &self,
            _name: &str,
            _arg_types: &[arrow::datatypes::DataType],
            _control: &dyn novarocks_scalar_types::PureCompileControl,
        ) -> Result<novarocks_functions::ResolvedAggregateSignature, crate::functions::ResolveError>
        {
            Err(crate::functions::ResolveError::UnknownFunction)
        }

        fn volatility(&self, _name: &str) -> crate::functions::FunctionVolatility {
            crate::functions::FunctionVolatility::Immutable
        }
    }

    static CATALOG: Catalog = Catalog;
    static STATISTICS: LazyLock<crate::planning::dml::DmlStatisticsSnapshot> =
        LazyLock::new(crate::planning::dml::DmlStatisticsSnapshot::empty);
    static FUNCTIONS: Functions = Functions;

    struct CountingTableCatalog {
        resolutions: AtomicUsize,
    }

    impl CountingTableCatalog {
        fn new() -> Self {
            Self {
                resolutions: AtomicUsize::new(0),
            }
        }

        fn resolution_count(&self) -> usize {
            self.resolutions.load(Ordering::Acquire)
        }
    }

    impl crate::catalog::PlannerTableProvider for CountingTableCatalog {
        fn resolve_table_for_analysis(
            &self,
            catalog: Option<&str>,
            database: &str,
            table: &str,
        ) -> Result<crate::catalog::ResolvedAnalyzerTable, String> {
            self.resolutions.fetch_add(1, Ordering::AcqRel);
            if table != "orders" {
                return Err(format!("unknown test table `{table}`"));
            }
            Ok(crate::catalog::ResolvedAnalyzerTable::from_planner(
                catalog,
                database,
                crate::planner::table::TableDef {
                    name: table.to_string(),
                    columns: vec![novarocks_catalog_types::schema::ColumnDef {
                        name: "order_id".to_string(),
                        data_type: arrow::datatypes::DataType::Int64,
                        nullable: false,
                        write_default: None,
                        logical_type: None,
                    }],
                    iceberg_row_lineage_metadata_columns: Vec::new(),
                    source: crate::planner::table::test_sql_scan_source(
                        crate::planner::table::SqlScanKind::ConnectorRead,
                    ),
                },
            ))
        }
    }

    impl SqlCatalogSnapshot for CountingTableCatalog {
        fn planner_table_provider(&self) -> &dyn crate::catalog::PlannerTableProvider {
            self
        }
    }

    #[derive(Default)]
    struct Cancellation(AtomicBool);

    impl Cancellation {
        fn request(&self) {
            self.0.store(true, Ordering::Release);
        }
    }

    impl SqlCancellationObservation for Cancellation {
        fn is_cancelled(&self) -> bool {
            self.0.load(Ordering::Acquire)
        }
    }

    fn control(deadline: Option<Instant>, cancellation: &Arc<Cancellation>) -> SqlCompileControl {
        SqlCompileControl::new(
            deadline,
            Arc::clone(cancellation) as Arc<dyn SqlCancellationObservation>,
        )
    }

    #[test]
    fn sql_request_control_is_the_pure_control_observation() {
        use novarocks_scalar_types::{CompileControlError, CompilePhase, PureCompileControl};
        let cancellation = Arc::new(Cancellation::default());
        let request_control = control(None, &cancellation);
        for units in [0, 256] {
            request_control
                .checkpoint(CompilePhase::FunctionSpecialization, units)
                .unwrap();
        }
        cancellation.request();
        assert_eq!(
            request_control.checkpoint(CompilePhase::Validate, 256),
            Err(CompileControlError::Cancelled)
        );
        assert_eq!(request_control.check(), Err(SqlCompileError::Cancelled));
        let active = Arc::new(Cancellation::default());
        let expired = control(Some(Instant::now() - Duration::from_secs(1)), &active);
        assert_eq!(
            expired.checkpoint(CompilePhase::Validate, 0),
            Err(CompileControlError::DeadlineExceeded)
        );
        assert_eq!(expired.check(), Err(SqlCompileError::DeadlineExceeded));
    }

    #[test]
    fn compiler_and_analyzer_control_keep_the_same_original_source() {
        use novarocks_failure_types::FailureProjection;
        use novarocks_scalar_types::{
            CompileControlError, owned_resources::layout::LayoutResourceError,
        };
        let raw = LayoutResourceError::SourceModel;
        let expected = raw.failure_fact();
        let cause = CompileControlError::from_domain(raw);
        let CompileControlError::Source(source) = &cause else {
            panic!("original source")
        };
        for error in [
            SqlCompileControl::compile_error(cause.clone()),
            SqlCompileError::from(AnalyzeError::control(cause.clone())),
        ] {
            let actual = error.source_failure().expect("original source");
            assert_eq!(actual, source);
            assert_eq!(actual.failure_fact(), expected);
        }
    }

    #[test]
    fn analyzer_control_keeps_all_outer_categories_and_semantic_errors() {
        use novarocks_scalar_types::CompileControlError;
        for (cause, expected) in [
            (CompileControlError::Cancelled, SqlCompileError::Cancelled),
            (
                CompileControlError::DeadlineExceeded,
                SqlCompileError::DeadlineExceeded,
            ),
            (
                CompileControlError::ResourceExhausted,
                SqlCompileError::ResourceExhausted,
            ),
        ] {
            let error = AnalyzeError::control(cause.clone());
            assert_eq!(error.control_error(), Some(cause));
            assert!(error.span().is_none());
            assert_eq!(SqlCompileError::from(error), expected);
        }
        let error = AnalyzeError::internal("ordinary analysis invariant");
        assert_eq!(error.control_error(), None);
        assert_eq!(
            SqlCompileError::from(error.clone()),
            SqlCompileError::Analyze(error)
        );
    }

    fn request(control: SqlCompileControl) -> SqlAnalyzeRequest<'static> {
        SqlAnalyzeRequest::new(
            SqlStatementInput::parsed_query(mv_analysis_query("select 1")),
            SqlCompileIntent::Query,
            SqlSessionContext {
                sql_semantics: crate::sql_mode::SqlSemanticSettings::default(),
                current_catalog: Some("iceberg".to_string()),
                current_database: "db".to_string(),
                optimizer_settings: SessionOptimizerSettings::default(),
            },
            SqlPlanningEnvironment::Distributed,
            &CATALOG,
            &FUNCTIONS,
            installed![Identity],
            None,
            crate::constant::test_constant_policy(),
            control,
        )
    }

    #[test]
    fn unknown_cast_target_preserves_its_span_and_respects_cancellation() {
        let sql = "SELECT CAST(1 AS mystery)";
        let analyze = |control| {
            let mut input = request(control);
            input.statement = SqlStatementInput::parsed_query(mv_analysis_query(sql));
            SqlCompiler::analyze(input)
        };
        let Err(SqlCompileError::Analyze(error)) = analyze(SqlCompileControl::unbounded()) else {
            panic!("expected an unknown type");
        };
        assert_eq!(
            error.kind(),
            crate::analyze_error::AnalyzeErrorKind::TypeMismatch
        );
        assert_eq!(error.message(), "Unknown type: mystery");
        let start = sql.find("mystery").unwrap();
        assert_eq!(
            error.span(),
            Some(novarocks_sql_parser::Span::new(
                start,
                start + "mystery".len()
            ))
        );
        let cancellation = Arc::new(Cancellation::default());
        cancellation.request();
        assert!(matches!(
            analyze(control(None, &cancellation)),
            Err(SqlCompileError::Cancelled)
        ));
    }

    fn analyze_then_optimize(
        request: SqlAnalyzeRequest<'_>,
    ) -> Result<SqlCompileOutput, SqlCompileError> {
        let control = request.control.clone();
        let analyzed = SqlCompiler::analyze(request)?.into_pending()?;
        SqlCompiler::optimize(SqlOptimizeRequest::new(
            analyzed,
            &STATISTICS,
            OptimizerWorkerCount::UNKNOWN,
            control,
        ))
    }

    fn table_request<'a>(
        catalog: &'a CountingTableCatalog,
        control: SqlCompileControl,
    ) -> SqlAnalyzeRequest<'a> {
        SqlAnalyzeRequest::new(
            SqlStatementInput::parsed_query(mv_analysis_query("select order_id from orders")),
            SqlCompileIntent::Query,
            SqlSessionContext {
                sql_semantics: crate::sql_mode::SqlSemanticSettings::default(),
                current_catalog: Some("iceberg".to_string()),
                current_database: "db".to_string(),
                optimizer_settings: SessionOptimizerSettings::default(),
            },
            SqlPlanningEnvironment::Distributed,
            catalog,
            &FUNCTIONS,
            installed![Aggregate],
            None,
            crate::constant::test_constant_policy(),
            control,
        )
    }

    fn missing_table_statistics() -> crate::planning::dml::DmlStatisticsSnapshot {
        crate::planning::dml::DmlStatisticsSnapshot::from_evidence([
            crate::planning::dml::DmlStatisticsEvidence::Missing {
                binding: crate::binding::SqlTableBindingId::new_for_test(1),
                label: "iceberg.db.orders".to_string(),
                reason: "statistics are not published".to_string(),
            },
        ])
    }

    fn imv_validation_input(validation: SqlImvRewriteValidation) -> SqlImvPlanningInput {
        SqlImvPlanningInput::new(
            crate::compiler::mv_rewrite::test_incremental_snapshot_handle(),
            validation,
        )
    }

    fn imv_validation_outcome(
        changed_rules: &[&'static str],
        aggregate_change_stream: bool,
    ) -> crate::planner::imv_rewrite::entrypoint::ImvRewriteOutcome {
        let mut trace = crate::optimizer::rewrite::trace::RewriteTrace::default();
        for rule in changed_rules {
            trace.rule_changed(
                crate::optimizer::rewrite::phase::RewritePhase::SemanticRewrite,
                rule,
                0,
            );
        }
        let mut annotation = crate::planner::imv_rewrite::annotation::ImvPlanAnnotation::default();
        if aggregate_change_stream {
            annotation.change_stream = crate::planner::imv_rewrite::change_stream::ImvChangeStreamDescriptor {
                aggregate: Some(
                    crate::planner::imv_rewrite::change_stream::AggregateChangeStreamDescriptor {
                        action_column_id: crate::column_id::ColumnId::new_for_test(1),
                        action_column_name: crate::common::CHANGE_OP_COLUMN.to_string(),
                        shape: crate::planner::imv_rewrite::change_stream::AggregateChangeStreamShape::UnionChangeStream,
                        target_state: crate::planner::imv_rewrite::change_stream::TargetStateProof {
                            present: true,
                        },
                        signed_state_aggregate: crate::planner::imv_rewrite::change_stream::SignedStateAggregateProof {
                            present: true,
                        },
                    },
                ),
            };
        }
        crate::planner::imv_rewrite::entrypoint::ImvRewriteOutcome {
            plan: crate::planner::logical::LogicalPlanNode::new(
                crate::planner::logical::LogicalPlanKind::Values(
                    crate::planner::payload::PlanValuesNode {
                        rows: Vec::new(),
                        columns: Vec::new(),
                    },
                ),
                Vec::new(),
                None,
            ),
            trace,
            annotation,
        }
    }

    #[test]
    fn sqlx2_request_keeps_sql_owned_cancellation_observation() {
        let cancellation = Arc::new(Cancellation::default());
        let request = request(control(None, &cancellation));
        assert_eq!(request.check_control(), Ok(()));
        assert_eq!(request.environment, SqlPlanningEnvironment::Distributed);
    }

    #[test]
    fn sqlx2_request_rejects_cancelled_control_before_compilation() {
        let cancellation = Arc::new(Cancellation::default());
        cancellation.request();
        assert!(matches!(
            analyze_then_optimize(request(control(None, &cancellation))),
            Err(SqlCompileError::Cancelled)
        ));
    }

    #[test]
    fn sqlx2_request_rejects_expired_deadline_before_compilation() {
        let cancellation = Arc::new(Cancellation::default());
        let deadline = Instant::now() - Duration::from_millis(1);
        assert!(matches!(
            analyze_then_optimize(request(control(Some(deadline), &cancellation))),
            Err(SqlCompileError::DeadlineExceeded)
        ));
    }

    #[test]
    fn two_phase_compiler_uses_typed_missing_without_reentering_catalog() {
        let catalog = CountingTableCatalog::new();
        let cancellation = Arc::new(Cancellation::default());
        let analyzed = SqlCompiler::analyze(table_request(&catalog, control(None, &cancellation)))
            .expect("phase one analyzes the table")
            .into_pending()
            .expect("query requires frozen statistics");
        assert_eq!(catalog.resolution_count(), 1);

        let statistics = missing_table_statistics();
        let output = SqlCompiler::optimize(SqlOptimizeRequest::new(
            analyzed,
            &statistics,
            OptimizerWorkerCount::UNKNOWN,
            SqlCompileControl::unbounded(),
        ))
        .expect("typed Missing is conservative, not fatal");
        assert!(output.is_optimized());
        assert_eq!(
            catalog.resolution_count(),
            1,
            "phase two must not resolve catalog tables"
        );
    }

    #[test]
    fn analyzed_query_does_not_retain_runtime_control() {
        let cancellation = Arc::new(Cancellation::default());
        let weak = Arc::downgrade(&cancellation);
        let analyzed = SqlCompiler::analyze(request(control(None, &cancellation)))
            .expect("analysis completes")
            .into_pending()
            .expect("query requires optimization");

        drop(cancellation);

        assert!(
            weak.upgrade().is_none(),
            "the analyzed value must not retain the cancellation capability"
        );
        drop(analyzed);
    }

    #[test]
    fn phase_two_fails_closed_when_snapshot_omits_analyzed_binding() {
        let catalog = CountingTableCatalog::new();
        let cancellation = Arc::new(Cancellation::default());
        let analyzed = SqlCompiler::analyze(table_request(&catalog, control(None, &cancellation)))
            .expect("phase one analyzes the table")
            .into_pending()
            .expect("query requires frozen statistics");

        let error = match SqlCompiler::optimize(SqlOptimizeRequest::new(
            analyzed,
            &crate::planning::dml::DmlStatisticsSnapshot::empty(),
            OptimizerWorkerCount::UNKNOWN,
            SqlCompileControl::unbounded(),
        )) {
            Ok(_) => panic!("an omitted binding token must be fatal"),
            Err(error) => error,
        };
        assert!(
            error.to_string().contains("binding is missing"),
            "unexpected missing-binding error: {error}"
        );
        assert_eq!(catalog.resolution_count(), 1);
    }

    #[test]
    fn phase_two_preserves_all_fatal_statistics_evidence() {
        use crate::planning::dml::{DmlStatisticsEvidence, DmlStatisticsFailure};

        let failures = [
            DmlStatisticsFailure::OwnerMismatch,
            DmlStatisticsFailure::IncarnationMismatch,
            DmlStatisticsFailure::DataVersionMismatch,
            DmlStatisticsFailure::CorruptEvidence("invalid bounds".to_string()),
        ];
        for failure in failures {
            let catalog = CountingTableCatalog::new();
            let cancellation = Arc::new(Cancellation::default());
            let analyzed =
                SqlCompiler::analyze(table_request(&catalog, control(None, &cancellation)))
                    .expect("phase one analyzes the table")
                    .into_pending()
                    .expect("query requires frozen statistics");
            let statistics = crate::planning::dml::DmlStatisticsSnapshot::from_evidence([
                DmlStatisticsEvidence::Fatal {
                    binding: crate::binding::SqlTableBindingId::new_for_test(1),
                    label: "iceberg.db.orders".to_string(),
                    failure: failure.clone(),
                },
            ]);

            let error = match SqlCompiler::optimize(SqlOptimizeRequest::new(
                analyzed,
                &statistics,
                OptimizerWorkerCount::UNKNOWN,
                SqlCompileControl::unbounded(),
            )) {
                Ok(_) => panic!("fatal statistics evidence must fail compilation: {failure:?}"),
                Err(error) => error,
            };
            assert!(
                error.to_string().contains("invalid"),
                "fatal evidence must retain an explicit statistics error: {error}"
            );
            assert_eq!(catalog.resolution_count(), 1);
        }
    }

    #[test]
    fn phase_two_observes_cancellation_after_analysis() {
        let catalog = CountingTableCatalog::new();
        let cancellation = Arc::new(Cancellation::default());
        let analyzed = SqlCompiler::analyze(table_request(&catalog, control(None, &cancellation)))
            .expect("phase one completes before cancellation")
            .into_pending()
            .expect("query requires frozen statistics");
        cancellation.request();

        assert!(matches!(
            SqlCompiler::optimize(SqlOptimizeRequest::new(
                analyzed,
                &STATISTICS,
                OptimizerWorkerCount::UNKNOWN,
                control(None, &cancellation),
            )),
            Err(SqlCompileError::Cancelled)
        ));
    }

    #[test]
    fn phase_two_observes_deadline_after_analysis() {
        let catalog = CountingTableCatalog::new();
        let cancellation = Arc::new(Cancellation::default());
        let deadline = Instant::now() + Duration::from_millis(100);
        let analyzed = SqlCompiler::analyze(table_request(
            &catalog,
            control(Some(deadline), &cancellation),
        ))
        .expect("phase one completes before the deadline")
        .into_pending()
        .expect("query requires frozen statistics");
        std::thread::sleep(deadline.saturating_duration_since(Instant::now()));

        assert!(matches!(
            SqlCompiler::optimize(SqlOptimizeRequest::new(
                analyzed,
                &STATISTICS,
                OptimizerWorkerCount::UNKNOWN,
                control(Some(deadline), &cancellation),
            )),
            Err(SqlCompileError::DeadlineExceeded)
        ));
    }

    #[test]
    fn sqlx2_request_models_metadata_planning_without_a_fake_backend() {
        let cancellation = Arc::new(Cancellation::default());
        let mut request = request(control(None, &cancellation));
        request.environment = SqlPlanningEnvironment::NotApplicable;
        assert_eq!(request.check_control(), Ok(()));
    }

    #[test]
    #[expect(
        clippy::field_reassign_with_default,
        reason = "The fixture assigns optimizer facts progressively so each test input remains explicit."
    )]
    fn compiler_session_settings_expose_static_predicate_pushdown_policy() {
        assert!(SessionOptimizerSettings::default().connector_static_predicate_pushdown_enabled());

        let mut disabled = SessionOptimizerSettings::default();
        disabled.enable_connector_static_predicate_pushdown = Some(false);
        assert!(!disabled.connector_static_predicate_pushdown_enabled());

        let mut enabled = SessionOptimizerSettings::default();
        enabled.enable_connector_static_predicate_pushdown = Some(true);
        assert!(enabled.connector_static_predicate_pushdown_enabled());
    }

    #[test]
    fn ordinary_explain_optimization_requires_final_completion() {
        let cancellation = Arc::new(Cancellation::default());
        let mut request = request(control(None, &cancellation));
        request.intent = SqlCompileIntent::Explain {
            level: ExplainLevel::Normal,
            analyze: false,
        };
        let output = analyze_then_optimize(request).expect("compile ordinary EXPLAIN");
        assert!(output.is_optimized());
        type ExplainLinesFn = fn(
            SqlCompileOutput,
            ExplainLevel,
            bool,
            &dyn novarocks_scalar_types::PureCompileControl,
        ) -> Result<Vec<String>, SqlCompileError>;
        let _: ExplainLinesFn = SqlCompileOutput::into_explain_lines;
    }

    #[test]
    fn grouped_topn_user_disable_reaches_the_public_optimize_entry() {
        use crate::optimizer::operator::{AggMode, Operator};
        fn inspect(node: &crate::optimizer::OptimizedOperatorNode, forbid_preagg: bool) -> usize {
            let own = usize::from(matches!(node.op, Operator::PhysicalTopN(_)));
            if own > 0 && forbid_preagg {
                assert!(!node.children.iter().any(|child| matches!(
                    &child.op, Operator::PhysicalHashAggregate(aggregate) if aggregate.mode == AggMode::Local
                )), "a row TopN must not consume partial groups");
            }
            own + node
                .children
                .iter()
                .map(|child| inspect(child, forbid_preagg))
                .sum::<usize>()
        }
        {
            for user_disabled in [false, true] {
                let catalog = CountingTableCatalog::new();
                let cancellation = Arc::new(Cancellation::default());
                let functions = test_metadata![Aggregate].clone();
                let mut input = table_request(&catalog, control(None, &cancellation));
                input.functions = Some(&functions);
                input.statement = SqlStatementInput::parsed_query(mv_analysis_query(
                    "SELECT order_id, COUNT(*) FROM orders GROUP BY order_id ORDER BY order_id LIMIT 10",
                ));
                if user_disabled {
                    input
                        .session
                        .optimizer_settings
                        .disabled_rules
                        .push("PushDownTopNToPreAgg".into());
                }
                let analyzed = SqlCompiler::analyze(input).unwrap().into_pending().unwrap();
                let must_disable = user_disabled;
                assert_eq!(
                    analyzed
                        .settings
                        .disabled_rules
                        .iter()
                        .filter(|name| name.eq_ignore_ascii_case("PushDownTopNToPreAgg"))
                        .count(),
                    usize::from(must_disable)
                );
                let output = SqlCompiler::optimize(SqlOptimizeRequest::new(
                    analyzed,
                    &missing_table_statistics(),
                    OptimizerWorkerCount::UNKNOWN,
                    SqlCompileControl::unbounded(),
                ))
                .unwrap()
                .into_optimized_output()
                .unwrap();
                assert!(inspect(&output.optimized_tree, must_disable) > 0);
                assert_eq!(catalog.resolution_count(), 1);
            }
        }
    }

    #[test]
    fn imv_refresh_explain_terminal_keeps_logical_rewrite_inside_sql() {
        let query = &mut novarocks_sql_parser::parser::parse_query("SELECT 1")
            .expect("query fixture parses");
        let cancellation = Arc::new(Cancellation::default());
        let input = imv_validation_input(SqlImvRewriteValidation::None);
        let request = imv_refresh_explain_request(
            query.clone(),
            &input,
            Some("ice".to_string()),
            "db".to_string(),
            SessionOptimizerSettings::default(),
            SqlPlanningEnvironment::NotApplicable,
            &CATALOG,
            &FUNCTIONS,
            installed![Identity],
            crate::constant::test_constant_policy(),
            control(None, &cancellation),
        );

        assert!(matches!(request.intent, SqlCompileIntent::LogicalOnly));
        assert!(matches!(
            request.environment,
            SqlPlanningEnvironment::NotApplicable
        ));
        assert!(request.imv_rewrite.is_some());
        let _: fn(SqlImvRefreshExplainContext<'_>) -> Result<Vec<String>, SqlCompileError> =
            compile_imv_refresh_explain_lines;
    }

    fn mv_analysis_query(sql: &str) -> Box<novarocks_sql_parser::ast::Query> {
        let query =
            &mut novarocks_sql_parser::parser::parse_query(sql).expect("MV analysis query parses");
        Box::new(query.clone())
    }

    #[test]
    fn mv_refresh_rejects_stored_legacy_mode_before_table_analysis() {
        let installation = installation![Value];

        let catalog = crate::planning::catalog::PlannerMemoryCatalog::default();
        let catalog = SqlPlannerTableSnapshot::new(&catalog);
        let functions = installation.metadata().clone();
        let error = analyze_mv_refresh_input(SqlMvRefreshAnalysisContext {
            sealed_functions: installation.clone(),
            constant_policy: crate::constant::test_constant_policy(),
            query: mv_analysis_query(
                "WITH SESSION sql_mode = 'ERROR_IF_OVERFLOW' SELECT k FROM missing_table",
            ),
            current_database: "db".to_string(),
            catalog: &catalog,
            functions: &functions,
            control: SqlCompileControl::unbounded(),
            subject: CheckSubject::Statement,
        })
        .expect_err("unsupported persisted semantics");
        assert!(error.to_string().starts_with("Unsupported:"));
        assert!(error.to_string().contains("ERROR_IF_OVERFLOW"));
        assert!(
            !error.to_string().contains("missing_table"),
            "guard precedes analyzer table materialization"
        );
    }

    #[test]
    fn mv_refresh_analysis_terminal_returns_only_opaque_analysis_input() {
        let installation = installation![Identity];

        let mut catalog = crate::planning::catalog::PlannerMemoryCatalog::default();
        catalog
            .create_database("db")
            .expect("create MV analysis database");
        catalog
            .register(
                "db",
                crate::planner::table::TableDef {
                    name: "orders".to_string(),
                    columns: vec![novarocks_catalog_types::schema::ColumnDef {
                        name: "order_id".to_string(),
                        data_type: arrow::datatypes::DataType::Int64,
                        nullable: false,
                        write_default: None,
                        logical_type: None,
                    }],
                    iceberg_row_lineage_metadata_columns: Vec::new(),
                    source: crate::planner::table::test_sql_scan_source(
                        crate::planner::table::SqlScanKind::ConnectorRead,
                    ),
                },
            )
            .expect("register catalog-visible MV table");
        let catalog = SqlPlannerTableSnapshot::new(&catalog);
        let functions = installation.metadata().clone();
        let input = analyze_mv_refresh_input(SqlMvRefreshAnalysisContext {
            sealed_functions: installation.clone(),
            constant_policy: crate::constant::test_constant_policy(),
            query: mv_analysis_query("SELECT order_id FROM orders"),
            current_database: "db".to_string(),
            catalog: &catalog,
            functions: &functions,
            control: SqlCompileControl::unbounded(),
            subject: CheckSubject::Statement,
        })
        .expect("analyze MV query through opaque terminal")
        .refresh_input;

        let facts = input.analysis_facts();
        assert_eq!(facts.output_columns.len(), 1);
        assert_eq!(facts.output_columns[0].name, "order_id");
        let _: fn(
            SqlMvRefreshAnalysisContext<'_>,
        ) -> Result<SqlMvDefinitionAnalysis, SqlCompileError> = analyze_mv_refresh_input;
    }

    #[test]
    fn mv_refresh_analysis_terminal_fails_closed_for_missing_table() {
        let installation = installation![Identity];

        let mut catalog = crate::planning::catalog::PlannerMemoryCatalog::default();
        catalog
            .create_database("db")
            .expect("create MV analysis database");
        let catalog = SqlPlannerTableSnapshot::new(&catalog);
        let functions = installation.metadata().clone();
        let error = analyze_mv_refresh_input(SqlMvRefreshAnalysisContext {
            sealed_functions: installation.clone(),
            constant_policy: crate::constant::test_constant_policy(),
            query: mv_analysis_query("SELECT order_id FROM missing_orders"),
            current_database: "db".to_string(),
            catalog: &catalog,
            functions: &functions,
            control: SqlCompileControl::unbounded(),
            subject: CheckSubject::Statement,
        })
        .expect_err("unregistered MV table must not analyze");
        assert!(
            error.to_string().contains("missing_orders"),
            "missing-table error must retain SQL analyzer context: {error}"
        );
    }

    #[test]
    fn array_agg_json_semantic_schema_survives_optimizer_and_exact_final_plan() {
        let installation = installation![Text, Collection, Conversion, Json, Aggregate];

        use arrow::datatypes::DataType;
        for sql in [
            "select array_agg(JSON_OBJECT('2' VALUE 3 RETURNING JSON)) as j, array_agg(cast(JSON_OBJECT('2' VALUE 3 RETURNING JSON) as varchar)) as s",
            "with q as (select cast(JSON_OBJECT('k' VALUE 1 RETURNING JSON) as json) as j) select array_agg(j) as j, array_agg(cast(j as varchar)) as s from q",
            "select concat(ARRAY[JSON_OBJECT('k' VALUE 1 RETURNING JSON)], ARRAY[JSON_OBJECT('k' VALUE 2 RETURNING JSON)]) as j, concat(cast(ARRAY[JSON_OBJECT('k' VALUE 1 RETURNING JSON), JSON_OBJECT('k' VALUE 2 RETURNING JSON)] as ARRAY(VARCHAR)), ARRAY['plain']) as s",
            "with q as (select [JSON_OBJECT('k' VALUE 1 RETURNING JSON),JSON_OBJECT('k' VALUE 2 RETURNING JSON)] as j) select concat(j, ARRAY[JSON_OBJECT('k' VALUE 3 RETURNING JSON)]) as j, concat(cast(j as ARRAY(VARCHAR)), ARRAY['plain']) as s from q",
        ] {
            let catalog = crate::planning::catalog::PlannerMemoryCatalog::default();
            let catalog_snapshot = SqlPlannerTableSnapshot::new(&catalog);
            let cancellation = Arc::new(Cancellation::default());
            let request = SqlAnalyzeRequest::new(
                SqlStatementInput::parsed_query(mv_analysis_query(sql)),
                SqlCompileIntent::Query,
                SqlSessionContext {
                    sql_semantics: crate::sql_mode::SqlSemanticSettings::default(),
                    current_catalog: None,
                    current_database: "default".into(),
                    optimizer_settings: SessionOptimizerSettings {
                        disabled_rules: vec!["FoldConstant".into()],
                        ..Default::default()
                    },
                },
                SqlPlanningEnvironment::Distributed,
                &catalog_snapshot,
                installation.metadata(),
                installation.clone(),
                None,
                crate::constant::test_constant_policy(),
                control(None, &cancellation),
            );
            let optimized = analyze_then_optimize(request)
                .unwrap()
                .into_optimized_output()
                .unwrap();
            let physical = crate::planner::optimizer_bridge::to_physical_plan(
                &optimized.optimized_tree,
                crate::optimizer::test_optimizer_control(),
            )
            .unwrap();
            let plan = crate::planner::distributed::build::lower_final_physical_plan(
                &physical,
                novarocks_physical_plan::PlanVersionId::try_new([41; 16]).unwrap(),
                novarocks_physical_plan::PipelineDopDomain {
                    min: 1,
                    max: 8,
                    requires_power_of_two: true,
                },
                optimized.function_catalog,
                installation.clone(),
                crate::constant::test_constant_policy(),
                &crate::compiler::SqlCompileControl::unbounded(),
            )
            .unwrap()
            .finish_observed(&crate::compiler::SqlCompileControl::unbounded())
            .unwrap();
            let result = plan.plan().result_port().unwrap();
            assert_eq!(result.fields.len(), 2);
            let DataType::List(json_item) = &result.fields[0].ty.data_type() else {
                panic!("expected JSON List");
            };
            let DataType::List(string_item) = &result.fields[1].ty.data_type() else {
                panic!("expected STRING List");
            };
            assert!(json_item.metadata().as_arc().is_none());
            assert!(string_item.metadata().as_arc().is_none());
            assert_eq!(
                result.fields[0].ty.child_at(0).unwrap().logical_type(),
                novarocks_scalar_types::ValueLogicalType::Json
            );
            assert_eq!(
                result.fields[1].ty.child_at(0).unwrap().logical_type(),
                novarocks_scalar_types::ValueLogicalType::Physical
            );
            // JSON objects cast to VARCHAR are admitted with the complete
            // target schema; actual object values must fail with Data9 at runtime.
            let mut json_text_cast_count = 0;
            for unit in plan
                .plan()
                .fragments()
                .values()
                .flat_map(|fragment| fragment.nodes().values())
                .filter_map(|node| node.expressions.as_ref())
            {
                for expression in unit.definitions() {
                    if let novarocks_expression_types::ExprKind::Cast {
                        expr,
                        cast_mode: mode,
                        target,
                        ..
                    } = &expression.kind
                    {
                        let source = unit.definition(*expr).expect("original CAST operand");
                        let source_leaf =
                            source.ty.child_at(0).unwrap_or_else(|| source.ty.clone());
                        if source_leaf.logical_type()
                            != novarocks_scalar_types::ValueLogicalType::Json
                            || expression.ty == source.ty
                        {
                            continue;
                        }
                        let result_leaf = expression
                            .ty
                            .child_at(0)
                            .unwrap_or_else(|| expression.ty.clone());
                        json_text_cast_count += 1;
                        assert_eq!(*mode, novarocks_scalar_types::TrinoCastMode::Explicit);
                        assert_eq!(target, expression.ty.data_type());
                        assert_eq!(
                            result_leaf.logical_type(),
                            novarocks_scalar_types::ValueLogicalType::Physical
                        );
                        assert_eq!(result_leaf.data_type(), &DataType::Utf8View);
                    }
                }
            }
            assert_eq!(json_text_cast_count, 1, "{sql}");
            let mut aggregate_count = 0;
            for fragment in plan.plan().fragments().values() {
                for node in fragment.nodes().values() {
                    if let novarocks_physical_plan::NodeKind::Aggregate { calls, .. } = &node.kind {
                        for call in calls {
                            aggregate_count += 1;
                            assert_eq!(
                                call.binding.function.function_id.as_str(),
                                "builtin.aggregate/array_agg/v1"
                            );
                            let DataType::List(item) =
                                &call.binding.function.result_type.data_type()
                            else {
                                panic!("expected physical aggregate List");
                            };
                            let novarocks_functions::FunctionArgumentType::Value(input) =
                                &call.binding.function.argument_types[0]
                            else {
                                panic!("aggregate input must be a value");
                            };
                            assert!(item.metadata().as_arc().is_none());
                            assert_eq!(
                                call.binding
                                    .function
                                    .result_type
                                    .child_at(0)
                                    .unwrap()
                                    .logical_type(),
                                input.logical_type()
                            );
                            let DataType::List(item) = &call
                                .binding
                                .merge_state
                                .as_ref()
                                .unwrap()
                                .intermediate_type
                                .data_type()
                            else {
                                panic!("expected state List")
                            };
                            assert!(item.metadata().as_arc().is_none());
                            assert_eq!(
                                call.binding
                                    .merge_state
                                    .as_ref()
                                    .unwrap()
                                    .intermediate_type
                                    .child_at(0)
                                    .unwrap()
                                    .logical_type(),
                                input.logical_type()
                            );
                        }
                    }
                }
            }
            if sql.contains("array_agg") {
                assert!(aggregate_count >= 1);
            }
        }
    }

    #[test]
    fn ordered_array_agg_nullable_json_union_reaches_exact_final_plan() {
        let installation = installation![Json, Aggregate];

        // Exact original public SQL source, using the ordinary builtin catalog
        // and compiler path, not a hand-built selected signature or expression.
        let sql = "WITH q AS (SELECT 1 AS n, JSON_OBJECT('k' VALUE 1 RETURNING JSON) AS j UNION ALL SELECT 2, JSON_OBJECT('k' VALUE 2 RETURNING JSON) UNION ALL SELECT 3, NULL) SELECT array_agg(j ORDER BY n) AS json_values, array_agg(CAST(j AS VARCHAR) ORDER BY n) AS string_values FROM q";
        let catalog = crate::planning::catalog::PlannerMemoryCatalog::default();
        let catalog_snapshot = SqlPlannerTableSnapshot::new(&catalog);
        let cancellation = Arc::new(Cancellation::default());
        let request = SqlAnalyzeRequest::new(
            SqlStatementInput::parsed_query(mv_analysis_query(sql)),
            SqlCompileIntent::Query,
            SqlSessionContext {
                sql_semantics: crate::sql_mode::SqlSemanticSettings::default(),
                current_catalog: None,
                current_database: "default".into(),
                optimizer_settings: SessionOptimizerSettings {
                    disabled_rules: vec!["FoldConstant".into()],
                    ..Default::default()
                },
            },
            SqlPlanningEnvironment::Distributed,
            &catalog_snapshot,
            installation.metadata(),
            installation.clone(),
            None,
            crate::constant::test_constant_policy(),
            control(None, &cancellation),
        );
        let optimized = analyze_then_optimize(request)
            .unwrap()
            .into_optimized_output()
            .unwrap();
        let physical = crate::planner::optimizer_bridge::to_physical_plan(
            &optimized.optimized_tree,
            crate::optimizer::test_optimizer_control(),
        )
        .unwrap();
        let authored = crate::planner::distributed::build::lower_final_physical_plan(
            &physical,
            novarocks_physical_plan::PlanVersionId::try_new([41; 16]).unwrap(),
            novarocks_physical_plan::PipelineDopDomain {
                min: 1,
                max: 8,
                requires_power_of_two: true,
            },
            optimized.function_catalog,
            installation.clone(),
            crate::constant::test_constant_policy(),
            &SqlCompileControl::unbounded(),
        )
        .unwrap()
        .finish_observed(&SqlCompileControl::unbounded())
        .unwrap();
        let output = authored.plan().result_port().unwrap();
        assert_eq!(output.fields.len(), 2);
        for (field, domain) in output.fields.iter().zip([
            novarocks_scalar_types::ValueLogicalType::Json,
            novarocks_scalar_types::ValueLogicalType::Physical,
        ]) {
            let arrow::datatypes::DataType::List(item) = field.ty.data_type() else {
                panic!("the original aggregate output must remain a List");
            };
            assert!(item.metadata().as_arc().is_none());
            let child = field.ty.child_at(0).unwrap();
            assert!(child.nullable(), "the original UNION includes SQL NULL");
            assert_eq!(child.logical_type(), domain);
        }
    }

    #[test]
    fn sqlx1_kernel_compiles_a_query_without_application_state() {
        let installation = installation![Identity];

        let catalog = crate::planning::catalog::PlannerMemoryCatalog::default();
        let catalog_snapshot = SqlPlannerTableSnapshot::new(&catalog);
        let cancellation = Arc::new(Cancellation::default());
        let request = SqlAnalyzeRequest::new(
            SqlStatementInput::parsed_query(mv_analysis_query("select 1")),
            SqlCompileIntent::Query,
            SqlSessionContext {
                sql_semantics: crate::sql_mode::SqlSemanticSettings::default(),
                current_catalog: None,
                current_database: "default".to_string(),
                optimizer_settings: SessionOptimizerSettings::default(),
            },
            SqlPlanningEnvironment::Distributed,
            &catalog_snapshot,
            installation.metadata(),
            installation.clone(),
            None,
            crate::constant::test_constant_policy(),
            control(None, &cancellation),
        );

        assert!(
            analyze_then_optimize(request)
                .expect("query compile")
                .is_optimized()
        );
    }

    #[test]
    fn sqlx2_kernel_compiles_a_query_from_sql_owned_inputs() {
        let installation = installation![Identity];

        let catalog = crate::planning::catalog::PlannerMemoryCatalog::default();
        let catalog_snapshot = SqlPlannerTableSnapshot::new(&catalog);
        let cancellation = Arc::new(Cancellation::default());
        let request = SqlAnalyzeRequest::new(
            SqlStatementInput::parsed_query(mv_analysis_query("select 1")),
            SqlCompileIntent::Query,
            SqlSessionContext {
                sql_semantics: crate::sql_mode::SqlSemanticSettings::default(),
                current_catalog: None,
                current_database: "default".to_string(),
                optimizer_settings: SessionOptimizerSettings::default(),
            },
            SqlPlanningEnvironment::Distributed,
            &catalog_snapshot,
            installation.metadata(),
            installation.clone(),
            None,
            crate::constant::test_constant_policy(),
            control(None, &cancellation),
        );

        assert!(
            analyze_then_optimize(request)
                .expect("query compile")
                .is_optimized()
        );
    }

    #[test]
    fn parsed_query_input_preserves_complex_types_and_escapes_without_sql_round_trip() {
        let query = &mut novarocks_sql_parser::parser::parse_query(
            r"SELECT CAST('{}' AS MAP<STRING, INT>), 'e\f'",
        )
        .expect("query fixture must parse");

        assert_eq!(
            parse_query(&SqlStatementInput::parsed_query(Box::new(query.clone()))),
            Ok(query.clone())
        );
    }

    #[test]
    fn sqlx1_kernel_write_root_requirement_is_validated_in_sql() {
        let installation = installation![Identity];

        let catalog = crate::planning::catalog::PlannerMemoryCatalog::default();
        let catalog_snapshot = SqlPlannerTableSnapshot::new(&catalog);
        let cancellation = Arc::new(Cancellation::default());
        let request = SqlAnalyzeRequest::new(
            SqlStatementInput::parsed_query(mv_analysis_query("select 1 as payload")),
            SqlCompileIntent::IcebergWrite {
                root_distribution: RootDistributionRequirement::ShuffleOutputName(
                    "missing".to_string(),
                ),
            },
            SqlSessionContext {
                sql_semantics: crate::sql_mode::SqlSemanticSettings::default(),
                current_catalog: None,
                current_database: "default".to_string(),
                optimizer_settings: SessionOptimizerSettings::default(),
            },
            SqlPlanningEnvironment::Distributed,
            &catalog_snapshot,
            installation.metadata(),
            installation.clone(),
            None,
            crate::constant::test_constant_policy(),
            control(None, &cancellation),
        );
        assert!(matches!(
            analyze_then_optimize(request),
            Err(SqlCompileError::InvalidRequest(error)) if error.contains("output column 'missing' not found")
        ));
    }

    #[test]
    fn iceberg_write_any_root_does_not_gather_before_the_writer() {
        let installation = installation![Identity];

        let catalog = crate::planning::catalog::PlannerMemoryCatalog::default();
        let catalog_snapshot = SqlPlannerTableSnapshot::new(&catalog);
        let cancellation = Arc::new(Cancellation::default());
        let request = SqlAnalyzeRequest::new(
            SqlStatementInput::parsed_query(mv_analysis_query("select 1 as payload")),
            SqlCompileIntent::IcebergWrite {
                root_distribution: RootDistributionRequirement::Any,
            },
            SqlSessionContext {
                sql_semantics: crate::sql_mode::SqlSemanticSettings::default(),
                current_catalog: None,
                current_database: "default".to_string(),
                optimizer_settings: SessionOptimizerSettings::default(),
            },
            SqlPlanningEnvironment::Distributed,
            &catalog_snapshot,
            installation.metadata(),
            installation.clone(),
            None,
            crate::constant::test_constant_policy(),
            control(None, &cancellation),
        );
        let optimized = analyze_then_optimize(request)
            .expect("write source compiles")
            .into_optimized_output()
            .expect("write source is optimized");
        let physical = crate::planner::optimizer_bridge::to_physical_plan(
            &optimized.optimized_tree,
            crate::optimizer::test_optimizer_control(),
        )
        .expect("write source lowers");
        assert!(
            !matches!(
                physical.kind,
                crate::planner::physical::PhysicalPlanKind::Redistribute(
                    crate::planner::physical::RedistributeNode {
                        mode: crate::planner::physical::RedistributeMode::Gather,
                        ..
                    }
                )
            ),
            "an Iceberg writer must receive the source before a query-result gather"
        );
    }

    #[test]
    fn sqlx2_kernel_rejects_missing_aggregate_rewrite_evidence() {
        let input = SqlImvPlanningInput::new(
            crate::compiler::mv_rewrite::test_incremental_snapshot_handle(),
            SqlImvRewriteValidation::Aggregate,
        );
        let outcome = crate::planner::imv_rewrite::entrypoint::ImvRewriteOutcome {
            plan: crate::planner::logical::LogicalPlanNode::new(
                crate::planner::logical::LogicalPlanKind::Values(
                    crate::planner::payload::PlanValuesNode {
                        rows: Vec::new(),
                        columns: Vec::new(),
                    },
                ),
                Vec::new(),
                None,
            ),
            trace: crate::optimizer::rewrite::trace::RewriteTrace::default(),
            annotation: crate::planner::imv_rewrite::annotation::ImvPlanAnnotation::default(),
        };

        assert!(matches!(
            validate_imv_rewrite_outcome(&input, &outcome),
            Err(SqlCompileError::Compilation(error)) if error.contains("RewriteAggregateState")
        ));
    }

    #[test]
    fn aggregate_refresh_rejects_unchanged_rewrite_outcome() {
        let error = validate_imv_rewrite_outcome(
            &imv_validation_input(SqlImvRewriteValidation::Aggregate),
            &imv_validation_outcome(&[], false),
        )
        .expect_err("aggregate refresh must not continue with unchanged rewrite outcome");
        assert!(
            error
                .to_string()
                .contains("did not apply RewriteAggregateState")
        );
    }

    #[test]
    fn aggregate_refresh_rejects_missing_merge_plan_evidence() {
        let error = validate_imv_rewrite_outcome(
            &imv_validation_input(SqlImvRewriteValidation::Aggregate),
            &imv_validation_outcome(&["RewriteAggregateState"], false),
        )
        .expect_err("aggregate refresh must require change stream in the rewrite plan");
        assert!(
            error
                .to_string()
                .contains("does not contain aggregate state change stream")
        );
    }

    #[test]
    fn join_aggregate_refresh_rejects_missing_join_rewrite_evidence() {
        let error = validate_imv_rewrite_outcome(
            &imv_validation_input(SqlImvRewriteValidation::JoinAggregate),
            &imv_validation_outcome(&["RewriteAggregateState"], true),
        )
        .expect_err("join aggregate refresh must require join rewrite evidence");
        assert!(error.to_string().contains("did not apply RewriteJoinDelta"));
    }

    #[test]
    fn join_aggregate_refresh_missing_merge_plan_uses_join_label() {
        let error = validate_imv_rewrite_outcome(
            &imv_validation_input(SqlImvRewriteValidation::JoinAggregate),
            &imv_validation_outcome(&["RewriteJoinDelta", "RewriteAggregateState"], false),
        )
        .expect_err("join aggregate refresh must require change stream in the rewrite plan");
        assert!(
            error.to_string().contains("iceberg join aggregate MV")
                && error
                    .to_string()
                    .contains("does not contain aggregate state change stream")
        );
    }

    #[test]
    fn branch_union_aggregate_refresh_rejects_missing_branch_union_rewrite_evidence() {
        let error = validate_imv_rewrite_outcome(
            &imv_validation_input(SqlImvRewriteValidation::BranchUnionAggregate),
            &imv_validation_outcome(&["RewriteAggregateState"], true),
        )
        .expect_err("branch UNION ALL aggregate refresh must require branch rewrite evidence");
        assert!(
            error.to_string().contains("branch UNION ALL aggregate")
                && error
                    .to_string()
                    .contains("did not apply RewriteBranchUnion")
        );
    }

    #[test]
    fn branch_union_aggregate_refresh_requires_state_merge_plan_evidence() {
        let error = validate_imv_rewrite_outcome(
            &imv_validation_input(SqlImvRewriteValidation::BranchUnionAggregate),
            &imv_validation_outcome(&["RewriteBranchUnion"], false),
        )
        .expect_err("branch UNION ALL aggregate refresh must require change-stream plan evidence");
        assert!(
            error
                .to_string()
                .contains("iceberg branch UNION ALL aggregate MV")
                && error
                    .to_string()
                    .contains("does not contain aggregate state change stream")
        );
    }

    #[test]
    fn branch_union_aggregate_refresh_accepts_branch_rewrite_with_change_stream_plan() {
        validate_imv_rewrite_outcome(
            &imv_validation_input(SqlImvRewriteValidation::BranchUnionAggregate),
            &imv_validation_outcome(&["RewriteBranchUnion"], true),
        )
        .expect("branch UNION ALL aggregate refresh should accept aggregate-state change-stream evidence");
    }

    #[test]
    fn aggregate_refresh_accepts_change_stream_descriptor_evidence() {
        validate_imv_rewrite_outcome(
            &imv_validation_input(SqlImvRewriteValidation::Aggregate),
            &imv_validation_outcome(&["RewriteAggregateState"], true),
        )
        .expect(
            "aggregate refresh should accept aggregate-state change-stream descriptor evidence",
        );
    }

    #[test]
    fn analyzed_root_policy_keeps_admitted_override_across_optimize_handoff() {
        use novarocks_scalar_types::DecimalOverflowPolicy::{OutputNull, ReportError};
        for (session, sql, expected) in [
            ("32", "SELECT 1", OutputNull),
            (
                "32",
                "WITH SESSION sql_mode = 'ERROR_IF_OVERFLOW' SELECT 1",
                ReportError,
            ),
            (
                "ERROR_IF_OVERFLOW",
                "WITH SESSION sql_mode = 32 SELECT 1",
                OutputNull,
            ),
            ("ERROR_IF_OVERFLOW", "SELECT 1", ReportError),
            ("32", "SELECT x FROM (SELECT 1 AS x) s", OutputNull),
        ] {
            let cancellation = Arc::new(Cancellation::default());
            let mut input = request(control(None, &cancellation));
            input.statement = SqlStatementInput::parsed_query(mv_analysis_query(sql));
            input.session.sql_semantics = input
                .session
                .sql_semantics
                .clone()
                .with_sql_mode(crate::sql_mode::SqlMode::from_assignment(session));
            let analyzed = SqlCompiler::analyze(input).unwrap().into_pending().unwrap();
            assert_eq!(analyzed.decimal_overflow_policy(), expected);
            let statistics = crate::planning::dml::DmlStatisticsSnapshot::default();
            let optimize = SqlOptimizeRequest::new(
                analyzed,
                &statistics,
                OptimizerWorkerCount::UNKNOWN,
                control(None, &cancellation),
            );
            assert_eq!(optimize.decimal_overflow_policy(), expected);
        }
    }

    #[test]
    fn derived_query_inherits_the_admitted_decimal_policy() {
        use crate::analysis::ExprKind;
        use crate::planner::logical::{LogicalPlanKind, LogicalPlanNode};
        use novarocks_scalar_types::DecimalOverflowPolicy::OutputNull;
        fn cast_policies(
            node: &LogicalPlanNode,
            out: &mut Vec<novarocks_scalar_types::DecimalOverflowPolicy>,
        ) {
            if let LogicalPlanKind::Project(project) = &node.kind {
                for item in &project.items {
                    if let ExprKind::Cast {
                        decimal_overflow_policy,
                        ..
                    } = &item.expr.kind
                    {
                        out.push(*decimal_overflow_policy);
                    }
                }
            }
            for child in &node.children {
                cast_policies(child, out);
            }
        }
        let cancellation = Arc::new(Cancellation::default());
        let request_control = control(None, &cancellation);
        let mut input = request(request_control.clone());
        input.statement = SqlStatementInput::parsed_query(mv_analysis_query(
            "SELECT x FROM (SELECT CAST(1 AS DECIMAL(18,6)) AS x) s",
        ));
        input.session.sql_semantics = input.session.sql_semantics.clone().with_sql_mode(
            crate::sql_mode::SqlMode::from_assignment("ALLOW_THROW_EXCEPTION"),
        );
        let analyzed = SqlCompiler::analyze(input).unwrap().into_pending().unwrap();
        assert_eq!(analyzed.decimal_overflow_policy(), OutputNull);
        let mut policies = Vec::new();
        cast_policies(&analyzed.logical_plan, &mut policies);
        assert_eq!(policies, [OutputNull]);
        SqlCompiler::optimize(SqlOptimizeRequest::new(
            analyzed,
            &STATISTICS,
            OptimizerWorkerCount::UNKNOWN,
            request_control,
        ))
        .unwrap()
        .into_optimized_output()
        .unwrap();
    }

    #[test]
    fn strict_cast_overflow_survives_folding_in_each_legacy_session_mode() {
        for (session_mode, sql) in [
            ("32", "SELECT CAST(1000 AS DECIMAL(3,0))"),
            (
                "32",
                "WITH SESSION sql_mode = 'ALLOW_THROW_EXCEPTION' SELECT CAST(1000 AS DECIMAL(3,0))",
            ),
            ("ALLOW_THROW_EXCEPTION", "SELECT CAST(1000 AS DECIMAL(3,0))"),
            (
                "ALLOW_THROW_EXCEPTION",
                "WITH SESSION sql_mode = 32 SELECT CAST(1000 AS DECIMAL(3,0))",
            ),
        ] {
            let cancellation = Arc::new(Cancellation::default());
            let request_control = control(None, &cancellation);
            let mut input = request(request_control.clone());
            input.statement = SqlStatementInput::parsed_query(mv_analysis_query(sql));
            input.session.sql_semantics = input
                .session
                .sql_semantics
                .clone()
                .with_sql_mode(crate::sql_mode::SqlMode::from_assignment(session_mode));
            let pending = SqlCompiler::analyze(input).unwrap().into_pending().unwrap();
            let optimized = SqlCompiler::optimize(SqlOptimizeRequest::new(
                pending,
                &STATISTICS,
                OptimizerWorkerCount::UNKNOWN,
                request_control,
            ))
            .unwrap()
            .into_optimized_output()
            .unwrap();
            let physical = crate::planner::optimizer_bridge::to_physical_plan(
                &optimized.optimized_tree,
                crate::optimizer::test_optimizer_control(),
            )
            .unwrap();
            fn projection_retains_cast(node: &crate::planner::physical::PhysicalPlanNode) -> bool {
                use crate::analysis::ExprKind;
                use crate::planner::physical::PhysicalPlanKind;
                matches!(&node.kind, PhysicalPlanKind::Project(project) if project.items.iter().any(|item| matches!(item.expr.kind, ExprKind::Cast { .. })))
                    || node.children.iter().any(projection_retains_cast)
            }
            assert!(
                projection_retains_cast(&physical),
                "{sql} in session {session_mode}"
            );
        }
    }
}
mod catalog_qualification;
mod completion;
mod completion_catalog;
pub(crate) use completion_catalog::policies::{BoundPolicy, PolicyOccurrence, PolicyParent};
pub use completion_catalog::policies::{
    PolicyBindings, RelationPolicyFacts, RelationPolicyRequest, SelectedPolicy,
};
mod completion_driver;
mod completion_predicate;
pub(crate) mod io_domain;
pub use crate::explain::io::IoFacts;
pub(crate) mod root_output;
mod root_render_type;
mod system_table_completion;
pub use completion::*;
pub use root_render_type::{
    ClientRenderSchemaError, RenderFamilyRequest, client_render_schema,
    client_render_schema_from_port, render_field_backing_for_declaration,
    render_field_for_declaration, validate_public_result_logical_identities,
};
pub(crate) mod mv_rewrite;

impl From<&str> for SqlCompileError {
    fn from(error: &str) -> Self {
        Self::Compilation(error.into())
    }
}

#[cfg(novarocks_dev_controls)]
pub use crate::planner::distributed::build::state_source_fixture::ordinary_union_source as ordinary_union_source_for_test;

#[cfg(novarocks_dev_controls)]
pub use crate::planner::distributed::build::state_author_fixture::{
    OrdinaryStateObservation, ordinary_state_observe_for_test,
};

#[cfg(novarocks_dev_controls)]
pub use crate::planner::distributed::build::state_source_fixture::ordinary_extrema_constant_state_source_for_test;

#[cfg(novarocks_dev_controls)]
pub use crate::planner::distributed::build::state_source_fixture::ordered_array_source_for_test;

#[cfg(test)]
mod range_envelope_behavior_tests;

#[cfg(test)]
mod map_subscript_value_type_tests;

#[cfg(test)]
mod binding_value_type_source_properties {
    use super::*;
    use novarocks_failure_types::FailureProjection;
    use std::error::Error;
    #[test]
    fn sql_compilation_keeps_constant_owner_reason_through_both_entrypoints() {
        for original in [
            novarocks_functions::ConstantError::Limit("actual owner policy"),
            novarocks_functions::ConstantError::Type(
                novarocks_scalar_types::ValueTypeError::TooDeep,
            ),
            novarocks_functions::ConstantError::Invalid("memory exhausted"),
        ] {
            let expected = original.failure_fact();
            for error in [
                SqlCompileError::from(original.clone()),
                SqlCompileError::from(novarocks_functions::FunctionBindingError::from(
                    original.clone(),
                )),
            ] {
                assert_eq!(error.source_failure().unwrap().failure_fact(), expected);
                let mut source: &(dyn Error + 'static) = &error;
                loop {
                    if let Some(actual) =
                        source.downcast_ref::<novarocks_functions::ConstantError>()
                    {
                        assert_eq!(actual, &original);
                        break;
                    }
                    source = source.source().expect("original constant owner source");
                }
            }
        }
    }
    #[test]
    fn sql_compilation_keeps_binding_type_source_and_neutral_fact() {
        for original in [
            novarocks_scalar_types::ValueTypeError::TooDeep,
            novarocks_scalar_types::ValueTypeError::UnknownLogicalMetadata,
        ] {
            let error =
                SqlCompileError::from(novarocks_functions::FunctionBindingError::from(original));
            assert_eq!(
                error.source_failure().unwrap().failure_fact(),
                original.failure_fact()
            );
            let mut source: &(dyn Error + 'static) = &error;
            loop {
                if let Some(actual) =
                    source.downcast_ref::<novarocks_scalar_types::ValueTypeError>()
                {
                    assert_eq!(actual, &original);
                    break;
                }
                source = source.source().expect("original binding value-type source");
            }
        }
    }
}
