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

//! Owned driver for the final physical-plan completion protocol.
//!
//! Every pending state in this module contains SQL values only. Catalog and
//! connector capabilities remain with the application that answers a typed
//! need batch. The optimizer is run only after the corresponding immutable
//! catalog, MV and statistics facts have been installed.

use crate::column_value_type::ColumnValueType;
use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;

pub(super) mod relations;
mod row_paths;
mod statistics_demand;
#[cfg(test)]
use arrow::datatypes::DataType;
use novarocks_physical_plan::{ConnectorReadOccurrenceId, PipelineDopDomain, PlanVersionId};

use super::completion::{
    CatalogRelationFact, CatalogRelationNeed, CompileNeedId, CompilerContinuation, CompilerStep,
    CompletionLimits, ConnectorReadColumnNeed, ConnectorReadFact, ConnectorReadNeed,
    ConnectorReadStaticContract, MaterializedViewFact, MaterializedViewNeed,
    MaterializedViewOutcome, SqlCompileRequest, SqlDisplayIntent, SqlNeedBatch, StatisticsFact,
    StatisticsNeed, connector_relation_need_from_sql_scan,
};
use super::completion_catalog::CatalogCompletionState;
use super::completion_predicate::{ConnectorPredicateColumn, lower_connector_predicates};
use super::mv_rewrite::{MvRewriteDefinitionIndex, SqlMvRewriteDefinitionFacts};
use super::relation_arguments::{
    RelationArgumentFact, RelationArgumentOccurrence, RelationArgumentPass,
};
use super::{
    OptimizerWorkerCount, SqlAnalyzeRequest, SqlAnalyzedQuery, SqlBoundQuery, SqlCompileControl,
    SqlCompileError, SqlCompileIntent, SqlCompiler, SqlFunctionCatalog, SqlPlannerTableSnapshot,
    SqlPlanningEnvironment, SqlSessionContext, SqlStatementInput,
};
use crate::binding::SqlTableBindingId;
use crate::catalog::TableLookupMode;
use crate::planner::logical::LogicalPlanKind;
use crate::planner::physical::PhysicalPlanNode;
use crate::planner::table::ScanSource;
use crate::planning::dml::DmlStatisticsSnapshot;

/// Fully owned SQL input for producing one immutable final physical plan.
///
/// The function catalog is snapshotted at construction. The constant evaluator
/// is the existing pure optimizer port; it cannot resolve catalog or connector
/// state. Neither a catalog nor a connector callback is accepted here.
pub struct SqlFinalPlanCompileRequest {
    version: PlanVersionId,
    statement: SqlStatementInput,
    intent: SqlCompileIntent,
    session: SqlSessionContext,
    environment: SqlPlanningEnvironment,
    functions: Arc<dyn SqlFunctionCatalog>,

    sealed_functions: Arc<novarocks_functions::PureEngineFunctionCatalog>,
    constant_policy: novarocks_functions::ConstantValidation,
    control: SqlCompileControl,
    dop_domain: novarocks_physical_plan::PipelineDopRequest,
    limits: CompletionLimits,
    require_relation_access: bool,
    is_show: bool,
    catalog_qualifications: super::CatalogQualifications,
}

impl fmt::Debug for SqlFinalPlanCompileRequest {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("SqlFinalPlanCompileRequest")
            .field("version", &self.version)
            .field("statement", &self.statement)
            .field("intent", &self.intent)
            .field("session", &self.session)
            .field("environment", &self.environment)
            .field("dop_domain", &self.dop_domain)
            .field("limits", &self.limits)
            .finish_non_exhaustive()
    }
}

impl SqlFinalPlanCompileRequest {
    #[expect(
        clippy::too_many_arguments,
        reason = "Each argument is an independently frozen final-plan input."
    )]
    pub fn new(
        version: PlanVersionId,
        statement: SqlStatementInput,
        intent: SqlCompileIntent,
        session: SqlSessionContext,
        environment: SqlPlanningEnvironment,
        functions: Arc<dyn SqlFunctionCatalog>,
        sealed_functions: Arc<novarocks_functions::PureEngineFunctionCatalog>,
        constant_policy: novarocks_functions::ConstantValidation,
        control: SqlCompileControl,
        dop_domain: novarocks_physical_plan::PipelineDopRequest,
        limits: CompletionLimits,
    ) -> Self {
        Self {
            version,
            statement,
            intent,
            session,
            environment,
            functions: functions.snapshot(),

            sealed_functions,
            constant_policy,
            control,
            dop_domain,
            limits,
            require_relation_access: false,
            is_show: false,
            catalog_qualifications: super::CatalogQualifications::default(),
        }
    }

    /// SHOW is lowered to a query but retains its own statistics requirements.
    pub fn for_show(mut self) -> Self {
        self.is_show = true;
        self
    }

    /// The coordinator requires a decision for every original relation,
    /// including when the incoming session has no identity. The step is always
    /// published, and logical planning starts only after it is answered.
    pub fn require_relation_access(mut self) -> Self {
        self.require_relation_access = true;
        self
    }

    pub fn with_catalog_qualifications(
        mut self,
        qualifications: super::CatalogQualifications,
    ) -> Self {
        self.catalog_qualifications = qualifications;
        self
    }

    pub fn quoted_metadata_catalogs(
        &self,
    ) -> Result<Vec<novarocks_connector_types::CatalogName>, SqlCompileError> {
        self.statement
            .quoted_metadata_catalogs(&self.session, &self.control)
    }

    /// Returns the immutable request control that must govern every fact round.
    /// The application may clone it before consuming this request, but cannot
    /// replace it with a broader deadline or a different cancellation view.
    pub const fn control(&self) -> &SqlCompileControl {
        &self.control
    }

    /// Parse the owned statement and publish the first exact observation need,
    /// or complete immediately when the query has no external relation.
    pub fn try_into_completion(self) -> Result<SqlCompileRequest, SqlCompileError> {
        let Self {
            version,
            statement,
            intent,
            session,
            environment,
            functions,

            sealed_functions,
            constant_policy,
            control,
            dop_domain,
            limits,
            require_relation_access,
            is_show,
            catalog_qualifications,
        } = self;
        control.check()?;
        validate_final_intent(&intent)?;
        validate_dop_domain(dop_domain.domain)?;
        let display_intent = display_intent(&intent);
        let root_session_admitted = statement.root_session_admitted();
        control.observe_final_plan(super::SqlFinalPlanEvent::AnalysisStarted);
        let query = super::parse_query(&statement)?;
        let query_semantics;
        let effective = if root_session_admitted {
            &session.sql_semantics
        } else {
            query_semantics = crate::sql_mode::query_sql_semantics(&session.sql_semantics, &query)
                .map_err(SqlCompileError::from)?;
            &query_semantics
        };
        let consumer_has_default_computation_semantics =
            effective.has_default_computation_semantics();
        // Retain the producer's actual checked constants across discovery and
        // catalog rounds. The loan is rebuilt against the admitted query;
        // syntax transformations must validate the original structural sites.
        let statement_relation = match &statement.kind {
            super::SqlStatementInputKind::StatementSystemRelationQuery { source, .. } => {
                Some(source.clone())
            }
            _ => None,
        };
        let prepared_parameters = statement.prepared_parameters;
        let materialized_source = match statement.kind {
            super::SqlStatementInputKind::MaterializedValuesQuery { source, .. } => {
                source.loan(&query, &control)?;
                Some(source)
            }
            _ => None,
        };
        let common = FinalPlanCommon {
            version,
            intent,
            session,
            environment,
            functions,

            sealed_functions,
            constant_policy,
            dop_domain,
            display_intent,
            materialized_source,
            prepared_parameters,
            root_session_admitted,
            consumer_has_default_computation_semantics,
            statement_relation,
            require_relation_access,
            is_show,
            catalog_qualifications,
            // `SqlCompilation::with_worker_count` replaces it before planning.
            workers: OptimizerWorkerCount::UNKNOWN,
            policy_applied: true,
        };

        let mut initial_catalog =
            CatalogCompletionState::try_new_with_qualifications_and_statement_relation(
                query,
                &[],
                &[],
                common.session.current_catalog.as_deref(),
                &common.session.current_database,
                TableLookupMode::SchemaOnly,
                0,
                common.catalog_qualifications.clone(),
                common.statement_relation.is_some(),
                super::CheckSubject::Statement,
            )?;
        initial_catalog.bind_period_context(
            &common.session.sql_semantics,
            common.prepared_parameters.as_ref(),
        );
        initial_catalog.hide_inaccessible_columns =
            common.session.sql_semantics.hide_inaccessible_columns();
        let step = catalog_or_analyze_step(common, initial_catalog, &control)?;
        Ok(SqlCompileRequest::pending(step, limits))
    }
}

fn validate_final_intent(intent: &SqlCompileIntent) -> Result<(), SqlCompileError> {
    match intent {
        SqlCompileIntent::Query | SqlCompileIntent::Explain { .. } => Ok(()),
        SqlCompileIntent::AnalyzeOnly | SqlCompileIntent::LogicalOnly => {
            Err(SqlCompileError::InvalidRequest(
                "final physical-plan completion does not accept a pre-physical terminal intent"
                    .to_string(),
            ))
        }
        SqlCompileIntent::IcebergWrite { .. } | SqlCompileIntent::ChangeStreamWrite => {
            Err(SqlCompileError::InvalidRequest(
                "final physical-plan completion for write intents is not installed".to_string(),
            ))
        }
    }
}

fn validate_dop_domain(domain: PipelineDopDomain) -> Result<(), SqlCompileError> {
    if domain.min == 0 || domain.max < domain.min {
        return Err(SqlCompileError::InvalidRequest(
            "final physical-plan DOP domain is invalid".to_string(),
        ));
    }
    if domain.requires_power_of_two
        && (!domain.min.is_power_of_two() || !domain.max.is_power_of_two())
    {
        return Err(SqlCompileError::InvalidRequest(
            "power-of-two final physical-plan DOP bounds must both be powers of two".to_string(),
        ));
    }
    Ok(())
}

fn display_intent(intent: &SqlCompileIntent) -> SqlDisplayIntent {
    match intent {
        SqlCompileIntent::Explain { level, analyze } => SqlDisplayIntent::Explain {
            level: *level,
            analyze: *analyze,
        },
        _ => SqlDisplayIntent::Execute,
    }
}

struct FinalPlanCommon {
    version: PlanVersionId,
    intent: SqlCompileIntent,
    session: SqlSessionContext,
    environment: SqlPlanningEnvironment,
    functions: Arc<dyn SqlFunctionCatalog>,

    sealed_functions: Arc<novarocks_functions::PureEngineFunctionCatalog>,
    constant_policy: novarocks_functions::ConstantValidation,
    dop_domain: novarocks_physical_plan::PipelineDopRequest,
    display_intent: SqlDisplayIntent,
    // Both variants hold Arc-backed constant collections. Cloning this source
    // for analysis preserves original pool/ordinal facts, not AST pointers.
    materialized_source: Option<super::materialized_values::MaterializedValues>,
    statement_relation: Option<super::StatementSystemRelationSource>,
    prepared_parameters: Option<Arc<super::SqlPreparedParameters>>,
    root_session_admitted: bool,
    consumer_has_default_computation_semantics: bool,
    require_relation_access: bool,
    is_show: bool,
    catalog_qualifications: super::CatalogQualifications,
    workers: OptimizerWorkerCount,
    /// Known once the analysis is complete.
    policy_applied: bool,
}

pub(crate) struct SqlPostAnalysisState<A = SqlAnalyzedQuery> {
    catalog: SqlCatalogCompletionState,
    analyzed: A,
    next_need_ordinal: u32,
}

impl SqlPostAnalysisState<SqlBoundQuery> {
    pub(super) fn bound_query(&self) -> &SqlBoundQuery {
        &self.analyzed
    }

    pub(super) fn explain_distributed_json(&mut self) {
        self.catalog.common.display_intent = SqlDisplayIntent::DistributedJson;
    }

    pub(super) fn explain_io(&mut self) {
        self.catalog.common.display_intent = SqlDisplayIntent::Io;
    }

    pub(super) fn set_worker_count(&mut self, workers: OptimizerWorkerCount) {
        self.catalog.common.workers = workers;
    }
}

pub(crate) struct SqlCatalogCompletionState {
    common: FinalPlanCommon,
    catalog: CatalogCompletionState,
}
impl SqlCatalogCompletionState {
    pub(super) fn is_discovery_round(&self) -> bool {
        self.catalog.is_discovery_round()
    }
}

pub(crate) struct SqlRelationArgumentCompletionState {
    catalog: SqlCatalogCompletionState,
    occurrences: Vec<RelationArgumentOccurrence>,
    next_need_ordinal: u32,
}

pub(crate) struct SqlStatisticsCompletionState {
    common: FinalPlanCommon,
    analyzed: SqlAnalyzedQuery,
    needs: Box<[StatisticsNeed]>,
    unrequested: Vec<(SqlTableBindingId, String)>,
    next_need_ordinal: u32,
}

pub(crate) struct SqlConnectorReadCompletionState {
    reader_filters: Option<Vec<crate::analysis::TypedExpr>>,
    common: FinalPlanCommon,
    root_semantics: super::root_output::RootOutputSemantics,
    physical: PhysicalPlanNode,
    needs: Box<[ConnectorReadNeed]>,
    system_needs: Box<[super::completion::SystemTableSnapshotNeed]>,
}

impl SqlConnectorReadCompletionState {
    pub(super) const fn kind(&self) -> super::completion::NeedKind {
        if self.system_needs.is_empty() {
            super::completion::NeedKind::ConnectorRead
        } else {
            super::completion::NeedKind::ConnectorInputs
        }
    }
}

/// Exact connector results paired with the scan occurrences that requested
/// them. The lowering visitor consumes every entry once. A binding alone is
/// insufficient because a self join has two independently negotiated reads.
pub(crate) struct FinalizedConnectorReadSet {
    entries: BTreeMap<ConnectorReadOccurrenceId, FinalizedConnectorRead>,
}

pub(crate) struct FinalizedConnectorRead {
    pub(crate) binding: SqlTableBindingId,
    pub(crate) contract: ConnectorReadStaticContract,
}

impl FinalizedConnectorReadSet {
    pub(crate) fn try_from_facts(
        facts: impl IntoIterator<Item = ConnectorReadFact>,
    ) -> Result<Self, SqlCompileError> {
        let mut entries = BTreeMap::new();
        for fact in facts {
            let occurrence = fact.occurrence();
            let binding = fact.binding();
            if entries
                .insert(
                    occurrence,
                    FinalizedConnectorRead {
                        binding,
                        contract: fact.into_contract(),
                    },
                )
                .is_some()
            {
                return Err(SqlCompileError::Compilation(format!(
                    "finalized connector reads repeat scan occurrence {}",
                    occurrence.get()
                )));
            }
        }
        Ok(Self { entries })
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    pub(crate) fn single_occurrence(&self) -> Result<ConnectorReadOccurrenceId, SqlCompileError> {
        let mut occurrences = self.entries.keys().copied();
        let occurrence = occurrences.next().ok_or_else(|| {
            SqlCompileError::Compilation(
                "single-scan final plan requires one finalized connector read".to_string(),
            )
        })?;
        if occurrences.next().is_some() {
            return Err(SqlCompileError::Compilation(
                "single-scan final plan received more than one finalized connector read"
                    .to_string(),
            ));
        }
        Ok(occurrence)
    }

    #[cfg(test)]
    pub(crate) fn single_for_test(
        binding: SqlTableBindingId,
        occurrence: ConnectorReadOccurrenceId,
        contract: ConnectorReadStaticContract,
    ) -> Self {
        Self {
            entries: BTreeMap::from([(occurrence, FinalizedConnectorRead { binding, contract })]),
        }
    }

    pub(crate) fn take(
        &mut self,
        binding: SqlTableBindingId,
        occurrence: ConnectorReadOccurrenceId,
    ) -> Result<FinalizedConnectorRead, SqlCompileError> {
        let read = self.entries.remove(&occurrence).ok_or_else(|| {
                SqlCompileError::Compilation(format!(
                    "physical scan occurrence {} for binding {binding:?} has no finalized connector read",
                    occurrence.get()
                ))
            })?;
        if read.binding != binding {
            return Err(SqlCompileError::Compilation(format!(
                "physical scan occurrence {} expects binding {binding:?} but its finalized connector read carries {:?}",
                occurrence.get(),
                read.binding
            )));
        }
        Ok(read)
    }

    pub(crate) fn ensure_consumed(self) -> Result<(), SqlCompileError> {
        if self.entries.is_empty() {
            return Ok(());
        }
        Err(SqlCompileError::Compilation(format!(
            "{} finalized connector reads were not consumed by physical lowering",
            self.entries.len()
        )))
    }
}

pub(super) fn resume_materialized_view(
    state: SqlPostAnalysisState,
    facts: Box<[MaterializedViewFact]>,
    control: &SqlCompileControl,
) -> Result<CompilerStep, SqlCompileError> {
    control.check()?;
    let mut definitions = Vec::<SqlMvRewriteDefinitionFacts>::new();
    for fact in facts {
        match fact.outcome() {
            MaterializedViewOutcome::Observed(observed) => {
                definitions.extend(observed.iter().cloned());
            }
            MaterializedViewOutcome::Missing { .. } => {}
        }
    }
    let SqlPostAnalysisState {
        catalog,
        mut analyzed,
        next_need_ordinal,
    } = state;
    if !definitions.is_empty() {
        let definitions = MvRewriteDefinitionIndex::try_new(definitions).map_err(|error| {
            SqlCompileError::Compilation(format!("MV completion facts: {error}"))
        })?;
        analyzed.mv_rewrite = super::mv_rewrite::analyze_candidates(
            &definitions,
            &catalog.catalog.rewrite_catalog()?,
            &analyzed.logical_plan,
            &analyzed.factory,
            &analyzed.function_catalog,
            &super::mv_rewrite::SqlMvCandidateNormalization {
                settings: analyzed.settings.clone(),
                decimal_overflow_policy: analyzed.decimal_overflow_policy,
                sealed_functions: Arc::clone(&analyzed.sealed_functions),
            },
            analyzed.constant_policy,
            control,
            false,
        )?;
    }
    statistics_or_optimize_step(catalog.common, analyzed, next_need_ordinal, control)
}

fn authorize_step(
    catalog: SqlCatalogCompletionState,
    mut analyzed: SqlBoundQuery,
    ordinal: u32,
    control: &SqlCompileControl,
) -> Result<CompilerStep, SqlCompileError> {
    control.check()?;
    let relations = analyzed.take_relation_access();
    // A consumer that requires this step also separates binding from planning
    // with it, so it is published even without a relation to check.
    if !catalog.common.require_relation_access
        && (relations.is_empty() || analyzed.session.sql_semantics.statement_session().is_none())
    {
        return rewrite_or_statistics_step(catalog, analyzed.plan()?, ordinal, control);
    }
    let next_need_ordinal = ordinal.checked_add(1).ok_or_else(|| {
        SqlCompileError::InvalidRequest("Relation access completion ordinal overflow".into())
    })?;
    Ok(CompilerStep::need(
        SqlNeedBatch::RelationAccess {
            id: CompileNeedId::new(ordinal),
            relations: relations.into_boxed_slice(),
        },
        CompilerContinuation::RelationAccess(Box::new(SqlPostAnalysisState {
            catalog,
            analyzed,
            next_need_ordinal,
        })),
    ))
}

pub(super) fn resume_relation_access(
    mut state: SqlPostAnalysisState<SqlBoundQuery>,
    control: &SqlCompileControl,
) -> Result<CompilerStep, SqlCompileError> {
    control.check()?;
    state.analyzed.control = control.clone();
    rewrite_or_statistics_step(
        state.catalog,
        state.analyzed.plan()?,
        state.next_need_ordinal,
        control,
    )
}

fn rewrite_or_statistics_step(
    catalog: SqlCatalogCompletionState,
    analyzed: SqlAnalyzedQuery,
    ordinal: u32,
    control: &SqlCompileControl,
) -> Result<CompilerStep, SqlCompileError> {
    if catalog.common.consumer_has_default_computation_semantics
        && analyzed.settings.mv_rewrite_enabled()
    {
        let relations = catalog.catalog.rewrite_relations();
        if !relations.is_empty() {
            let need = MaterializedViewNeed::try_new(CompileNeedId::new(ordinal), relations)
                .map_err(|error| SqlCompileError::Compilation(error.to_string()))?;
            let next_need_ordinal = ordinal.checked_add(1).ok_or_else(|| {
                SqlCompileError::InvalidRequest("MV completion ordinal overflow".into())
            })?;
            return Ok(CompilerStep::need(
                SqlNeedBatch::MaterializedViews(Box::from([need])),
                CompilerContinuation::materialized_view(SqlPostAnalysisState {
                    catalog,
                    analyzed,
                    next_need_ordinal,
                }),
            ));
        }
    }
    statistics_or_optimize_step(catalog.common, analyzed, ordinal, control)
}

pub(super) fn resume_catalog(
    mut state: SqlCatalogCompletionState,
    facts: Box<[CatalogRelationFact]>,
    control: &SqlCompileControl,
) -> Result<CompilerStep, SqlCompileError> {
    control.check()?;
    state.catalog.accept_facts(facts, control)?;
    if !state.catalog.needs().is_empty() {
        let needs = query_catalog_needs(&state.common, &state.catalog);
        return Ok(CompilerStep::need(
            SqlNeedBatch::CatalogRelations(needs),
            CompilerContinuation::catalog(state),
        ));
    }
    analyze_completed_catalog(state, control)
}

fn query_catalog_needs(
    common: &FinalPlanCommon,
    catalog: &CatalogCompletionState,
) -> Box<[CatalogRelationNeed]> {
    let needs = catalog.needs().iter().cloned();
    if common.consumer_has_default_computation_semantics {
        needs
            .map(CatalogRelationNeed::with_fresh_mv_storage)
            .collect()
    } else {
        needs.collect()
    }
}

fn catalog_or_analyze_step(
    common: FinalPlanCommon,
    catalog: CatalogCompletionState,
    control: &SqlCompileControl,
) -> Result<CompilerStep, SqlCompileError> {
    if !catalog.needs().is_empty() {
        let needs = query_catalog_needs(&common, &catalog);
        let state = SqlCatalogCompletionState { common, catalog };
        return Ok(CompilerStep::need(
            SqlNeedBatch::CatalogRelations(needs),
            CompilerContinuation::catalog(state),
        ));
    }

    analyze_completed_catalog(SqlCatalogCompletionState { common, catalog }, control)
}

fn analyze_completed_catalog(
    state: SqlCatalogCompletionState,
    control: &SqlCompileControl,
) -> Result<CompilerStep, SqlCompileError> {
    if !state.catalog.has_table_changes() {
        return analyze_catalog_relations(state, control);
    }
    let semantics = if state.common.root_session_admitted {
        state.common.session.sql_semantics.clone()
    } else {
        crate::sql_mode::query_sql_semantics(
            &state.common.session.sql_semantics,
            state.catalog.query(),
        )?
    };
    let needs = state.catalog.prepare_table_changes(
        Arc::clone(&state.common.functions),
        Arc::clone(&state.common.sealed_functions),
        &semantics,
        state.common.constant_policy,
        state.common.prepared_parameters.as_deref(),
        control,
    )?;
    if !needs.is_empty() {
        return Ok(CompilerStep::need(
            SqlNeedBatch::TableChanges(needs),
            CompilerContinuation::TableChanges(Box::new(state)),
        ));
    }
    analyze_catalog_relations(state, control)
}

pub(super) fn resume_table_changes(
    mut state: SqlCatalogCompletionState,
    facts: Box<[super::TableChangesFact]>,
    control: &SqlCompileControl,
) -> Result<CompilerStep, SqlCompileError> {
    control.check()?;
    state.catalog.install_table_changes(facts)?;
    analyze_catalog_relations(state, control)
}

fn analyze_catalog_relations(
    state: SqlCatalogCompletionState,
    control: &SqlCompileControl,
) -> Result<CompilerStep, SqlCompileError> {
    let pass = RelationArgumentPass::request(
        Arc::clone(&state.common.sealed_functions),
        state.catalog.next_need_ordinal(),
    );
    let analyzed = analyze_with_completed_catalog(&state, &pass, control)?;
    let (occurrences, next_need_ordinal) = pass.into_requests();
    if occurrences.is_empty() {
        let analyzed = analyzed.ok_or_else(|| {
            SqlCompileError::InvalidRequest("Catalog analysis did not publish a plan".into())
        })?;
        return authorize_step(state, analyzed, next_need_ordinal, control);
    }
    let needs = RelationArgumentPass::needs(&occurrences);
    Ok(CompilerStep::need(
        SqlNeedBatch::RelationArguments(needs),
        CompilerContinuation::RelationArgument(Box::new(SqlRelationArgumentCompletionState {
            catalog: state,
            occurrences,
            next_need_ordinal,
        })),
    ))
}

pub(super) fn resume_relation_arguments(
    state: SqlRelationArgumentCompletionState,
    facts: Box<[RelationArgumentFact]>,
    control: &SqlCompileControl,
) -> Result<CompilerStep, SqlCompileError> {
    let pass = RelationArgumentPass::resume(state.occurrences, facts, control)?;
    let analyzed =
        analyze_with_completed_catalog(&state.catalog, &pass, control)?.ok_or_else(|| {
            SqlCompileError::InvalidRequest("Relation analysis still needs arguments".into())
        })?;
    pass.check_consumed()?;
    authorize_step(state.catalog, analyzed, state.next_need_ordinal, control)
}

fn analyze_with_completed_catalog(
    state: &SqlCatalogCompletionState,
    pass: &RelationArgumentPass,
    control: &SqlCompileControl,
) -> Result<Option<SqlBoundQuery>, SqlCompileError> {
    let fact_catalog = state.catalog.completed_catalog()?;
    analyze_with_catalog(
        &state.common,
        state.catalog.query().clone(),
        &fact_catalog,
        Some(pass),
        control,
    )
}

fn analyze_with_catalog(
    common: &FinalPlanCommon,
    query: novarocks_sql_parser::ast::Query,
    catalog: &dyn crate::catalog::PlannerTableProvider,
    relation_arguments: Option<&RelationArgumentPass>,
    control: &SqlCompileControl,
) -> Result<Option<SqlBoundQuery>, SqlCompileError> {
    let catalog = SqlPlannerTableSnapshot::new(catalog);
    let query = Box::new(query);
    let mut statement = match (&common.statement_relation, &common.materialized_source) {
        (Some(source), _) => SqlStatementInput {
            kind: super::SqlStatementInputKind::StatementSystemRelationQuery {
                query,
                source: source.clone(),
            },
            prepared_parameters: None,
        },
        (None, Some(source)) => {
            // Resolve a fresh loan only over the actual query entering this
            // analysis round, under the original request control. No pointer
            // map or inferred literal is carried through AST cloning.
            source.loan(&query, control)?;
            SqlStatementInput {
                kind: super::SqlStatementInputKind::MaterializedValuesQuery {
                    query,
                    source: source.clone(),
                },
                prepared_parameters: None,
            }
        }
        (None, None) if common.root_session_admitted => {
            SqlStatementInput::query_with_admitted_session(query)
        }
        (None, None) => SqlStatementInput::parsed_query(query),
    };
    statement.prepared_parameters = common.prepared_parameters.clone();
    let mut request = SqlAnalyzeRequest::new(
        statement,
        common.intent.clone(),
        common.session.clone(),
        common.environment,
        &catalog,
        common.functions.as_ref(),
        Arc::clone(&common.sealed_functions),
        None,
        common.constant_policy,
        control.clone(),
    );
    request.relation_arguments = relation_arguments;
    let analyzed = SqlCompiler::bind_query(request);
    if !matches!(analyzed, Ok(None)) {
        control.observe_final_plan(super::SqlFinalPlanEvent::AnalysisFinished);
    }
    analyzed
}

fn statistics_or_optimize_step(
    common: FinalPlanCommon,
    mut analyzed: SqlAnalyzedQuery,
    first_need_ordinal: u32,
    control: &SqlCompileControl,
) -> Result<CompilerStep, SqlCompileError> {
    let statistics_demand::Completion {
        needs,
        unrequested,
        next_need_ordinal,
    } = statistics_demand::collect(&common, &mut analyzed, first_need_ordinal, control)?;
    if needs.is_empty() {
        return optimize_and_prepare_connector(
            common,
            analyzed,
            DmlStatisticsSnapshot::from_completion([], unrequested),
            next_need_ordinal,
            control,
        );
    }
    Ok(CompilerStep::need(
        SqlNeedBatch::Statistics(needs.clone()),
        CompilerContinuation::statistics(SqlStatisticsCompletionState {
            common,
            analyzed,
            needs,
            unrequested,
            next_need_ordinal,
        }),
    ))
}

pub(super) fn resume_statistics(
    mut state: SqlStatisticsCompletionState,
    facts: Box<[StatisticsFact]>,
    control: &SqlCompileControl,
) -> Result<CompilerStep, SqlCompileError> {
    control.check()?;
    let expected = state
        .needs
        .iter()
        .map(|need| (need.id(), need.binding()))
        .collect::<BTreeMap<_, _>>();
    let mut estimates = BTreeMap::new();
    let mut evidence = Vec::with_capacity(facts.len());
    for mut fact in facts {
        if expected.get(&fact.id()).copied() != Some(fact.binding()) {
            return Err(SqlCompileError::Compilation(format!(
                "statistics completion fact {} does not match the requested binding",
                fact.id().get()
            )));
        }
        if let Some(estimate) = fact.statement_estimate.take() {
            estimates.insert(fact.binding(), Arc::new(estimate));
        }
        evidence.push(fact.into_evidence());
    }
    if !estimates.is_empty() {
        let mut pending = vec![&mut state.analyzed.logical_plan];
        while let Some(node) = pending.pop() {
            control.check()?;
            if let LogicalPlanKind::Scan(scan) = &mut node.kind {
                let ScanSource::Sql(source) = &mut scan.table.source;
                source.estimate = estimates.get(&source.binding).cloned();
            }
            pending.extend(&mut node.children);
        }
    }
    optimize_and_prepare_connector(
        state.common,
        state.analyzed,
        DmlStatisticsSnapshot::from_completion(evidence, state.unrequested),
        state.next_need_ordinal,
        control,
    )
}

fn optimize_and_prepare_connector(
    common: FinalPlanCommon,
    analyzed: SqlAnalyzedQuery,
    statistics_snapshot: DmlStatisticsSnapshot,
    next_need_ordinal: u32,
    control: &SqlCompileControl,
) -> Result<CompilerStep, SqlCompileError> {
    if common.display_intent == SqlDisplayIntent::DistributedJson {
        analyzed.factory.access.check_display_expressions(control)?;
    }
    let filters = (common.display_intent == SqlDisplayIntent::Io
        && analyzed.factory.access.policy_applied())
    .then(|| analyzed.factory.access.reader_filters.clone());
    optimize_to_physical(
        analyzed,
        &statistics_snapshot,
        common,
        filters,
        next_need_ordinal,
        control,
    )
}

impl SqlCompiler {
    /// Complete an already captured aggregate MV verification query through
    /// the normal statistics, exact connector, and authored-plan owners.
    pub fn prepare_mv_content_verification(
        analyzed: SqlAnalyzedQuery,
        session: SqlSessionContext,
        statistics: DmlStatisticsSnapshot,
        workers: OptimizerWorkerCount,
        version: PlanVersionId,
        dop_domain: novarocks_physical_plan::PipelineDopRequest,
        control: &SqlCompileControl,
    ) -> Result<SqlCompileRequest, SqlCompileError> {
        control.check()?;
        validate_dop_domain(dop_domain.domain)?;
        if !matches!(
            &analyzed.logical_plan.kind,
            LogicalPlanKind::ContentApply(spec) if spec.verify_only
        ) || !matches!(analyzed.intent, SqlCompileIntent::Query)
            || session.optimizer_settings != analyzed.settings
            || session.sql_semantics != analyzed.semantic_settings
        {
            return Err(SqlCompileError::InvalidRequest(
                "MV delete verification requires its original read-only analysis and session"
                    .into(),
            ));
        }
        let common = FinalPlanCommon {
            version,
            intent: SqlCompileIntent::Query,
            session,
            environment: SqlPlanningEnvironment::Distributed,
            functions: analyzed.function_catalog.clone(),
            sealed_functions: analyzed.sealed_functions.clone(),
            constant_policy: analyzed.constant_policy,
            dop_domain,
            display_intent: SqlDisplayIntent::Execute,
            materialized_source: None,
            statement_relation: None,
            prepared_parameters: None,
            root_session_admitted: true,
            consumer_has_default_computation_semantics: false,
            require_relation_access: false,
            is_show: false,
            catalog_qualifications: super::CatalogQualifications::default(),
            workers,
            policy_applied: true,
        };
        let step = optimize_and_prepare_connector(common, analyzed, statistics, 0, control)?;
        Ok(SqlCompileRequest::pending(
            step,
            super::DEFAULT_COMPLETION_LIMITS,
        ))
    }
}

/// The optimizer result and the immutable base-table facts it consumed travel
/// together until final-plan completion. Connector negotiation cannot replace them.
struct OptimizedPhysicalPlan {
    functions: Arc<dyn SqlFunctionCatalog>,
    physical: PhysicalPlanNode,
    root_semantics: super::root_output::RootOutputSemantics,
}

fn optimize_to_physical(
    analyzed: SqlAnalyzedQuery,
    statistics_snapshot: &DmlStatisticsSnapshot,
    mut common: FinalPlanCommon,
    filters: Option<Vec<crate::analysis::TypedExpr>>,
    next_need_ordinal: u32,
    control: &SqlCompileControl,
) -> Result<CompilerStep, SqlCompileError> {
    let workers = common.workers;
    let SqlAnalyzedQuery {
        root_semantics,
        logical_plan,
        factory,
        intent,
        settings,
        semantic_settings: _,
        decimal_overflow_policy,
        change_stream: _,
        mv_rewrite,
        function_catalog,

        sealed_functions,
        constant_policy,
    } = analyzed;
    common.policy_applied = factory.access.policy_applied();
    control.check()?;
    let mut scalar_arena =
        crate::optimizer::scalar::ScalarArena::with_constant_policy(constant_policy);
    let mut optimizer_expr = crate::planner::optimizer_bridge::logical::try_to_optimizer_expr(
        &logical_plan,
        &mut scalar_arena,
        control,
    )?;
    let mut statistics = super::collect_statistics(statistics_snapshot, &mut optimizer_expr)?;
    control.check()?;
    let (mv_rewrite, factory) = super::mv_rewrite::attach_candidate_statistics(
        mv_rewrite,
        statistics_snapshot,
        &mut statistics,
        factory,
    )?;
    let super::mv_rewrite::SqlMvRewritePreparation {
        candidates,
        diagnostics: _,
        constant_policy: mv_constant_policy,
    } = mv_rewrite;
    if mv_constant_policy != constant_policy {
        return Err(SqlCompileError::InvalidRequest(
            "MV constant policy differs from its analyzed request".into(),
        ));
    }
    let root_distribution = match &intent {
        SqlCompileIntent::IcebergWrite { root_distribution } => {
            super::resolve_root_distribution_requirement(&logical_plan, root_distribution)?
        }
        SqlCompileIntent::Query if matches!(&logical_plan.kind, LogicalPlanKind::ContentApply(spec) if spec.verify_only) => {
            Some(crate::optimizer::property::DistributionSpec::Any)
        }
        _ => None,
    };
    let environment = crate::optimizer::OptimizerEnvironment::new(
        &settings,
        workers,
        Arc::clone(&function_catalog),
        Arc::clone(&sealed_functions),
        decimal_overflow_policy,
        control,
    )
    .with_statement_services(control);
    let allow_relations = settings.connector_pushdown_enabled() && root_distribution.is_none();
    if relations::capable(&optimizer_expr, allow_relations) {
        let rewritten = crate::optimizer::rewrite_for_relations(
            optimizer_expr,
            scalar_arena,
            &statistics.snapshot,
            factory,
            candidates,
            root_distribution,
            environment,
        )?;
        common.functions = function_catalog;
        common.sealed_functions = sealed_functions;
        common.session.optimizer_settings = settings;
        return relations::begin(
            common,
            filters,
            root_semantics,
            decimal_overflow_policy,
            next_need_ordinal,
            rewritten,
            allow_relations,
            control,
        );
    }
    let optimized = match root_distribution {
        Some(distribution) => crate::optimizer::optimize_with_root_distribution(
            optimizer_expr,
            scalar_arena,
            &statistics.snapshot,
            factory,
            distribution,
            environment,
        ),
        None => crate::optimizer::optimize(
            optimizer_expr,
            scalar_arena,
            &statistics.snapshot,
            factory,
            candidates,
            environment,
        ),
    }?;
    control.check()?;
    let physical = crate::planner::optimizer_bridge::to_physical_plan(&optimized, control)?;
    root_semantics
        .domains(&physical.output_columns)
        .map_err(SqlCompileError::Compilation)?;
    connector_or_ready_step(
        common,
        OptimizedPhysicalPlan {
            functions: function_catalog,
            root_semantics,
            physical,
        },
        filters,
        next_need_ordinal,
        control,
    )
}

fn connector_or_ready_step(
    mut common: FinalPlanCommon,
    optimized: OptimizedPhysicalPlan,
    reader_filters: Option<Vec<crate::analysis::TypedExpr>>,
    next_need_ordinal: u32,
    control: &SqlCompileControl,
) -> Result<CompilerStep, SqlCompileError> {
    let OptimizedPhysicalPlan {
        functions,
        mut physical,
        root_semantics,
    } = optimized;
    // Retain the exact catalogue snapshot that authored optimizer bindings,
    // rather than the earlier request snapshot whose outer owner may differ.
    common.functions = functions;
    let effects = crate::analysis::scalar_effects::ScalarEffectQuery {
        functions: Some(common.functions.as_ref()),
        control,
    };
    crate::planner::physical::plan_local_windows(
        &mut physical,
        common.dop_domain.requested,
        common.dop_domain.domain,
        control,
    )?;
    crate::planner::physical::runtime_filter_placement::place_runtime_filters_for_compiled(
        &mut physical,
        &common.session.optimizer_settings,
        &effects,
        control,
    )?;
    let (physical, needs, system_needs) = collect_connector_inputs(
        physical,
        next_need_ordinal,
        &common.session.optimizer_settings,
        !matches!(
            common.display_intent,
            SqlDisplayIntent::Io
                | SqlDisplayIntent::DistributedJson
                | SqlDisplayIntent::Explain { analyze: false, .. }
        ),
        &effects,
    )?;
    if !needs.is_empty() || !system_needs.is_empty() {
        return Ok(CompilerStep::need(
            if system_needs.is_empty() {
                SqlNeedBatch::ConnectorReads(needs.clone())
            } else {
                SqlNeedBatch::ConnectorInputs {
                    reads: needs.clone(),
                    system_tables: system_needs.clone(),
                }
            },
            CompilerContinuation::connector_read(SqlConnectorReadCompletionState {
                reader_filters,
                common,
                physical,
                root_semantics,
                needs,
                system_needs,
            }),
        ));
    }
    if common.display_intent == SqlDisplayIntent::Io {
        return super::IoFacts::collect(
            &physical,
            FinalizedConnectorReadSet::try_from_facts([])?,
            reader_filters.as_deref(),
            &effects,
            control,
        )
        .map(Box::new)
        .map(CompilerStep::Io);
    }
    let mut json = (common.display_intent == SqlDisplayIntent::DistributedJson)
        .then(crate::explain::distributed_json::facts::Facts::default);
    let draft = crate::planner::distributed::build::lower_final_physical_plan_with_root_semantics(
        &physical,
        common.version,
        common.dop_domain.domain,
        None,
        root_semantics,
        common.functions,
        Arc::clone(&common.sealed_functions),
        common.constant_policy,
        control,
        json.as_mut(),
    )
    .map_err(SqlCompileError::from)?
    .with_policy_applied(common.policy_applied);
    let display = json
        .into_iter()
        .map(super::SqlDisplayAnnotation::distributed)
        .collect::<Vec<_>>();
    Ok(CompilerStep::ready(
        common.version,
        draft,
        common.display_intent,
        display,
    ))
}

type CollectedConnectorInputs = (
    PhysicalPlanNode,
    Box<[ConnectorReadNeed]>,
    Box<[super::completion::SystemTableSnapshotNeed]>,
);

/// State every connector read one physical plan performs, and address each of
/// its scans by the occurrence that read will be accounted for under.
///
/// A statement reaches this through the completion protocol. A write reaches
/// it directly, because a write is compiled by the owner that sealed its
/// target rather than driven need-by-need -- but it states the same needs, so
/// it states them the same way.
pub(crate) fn collect_connector_inputs(
    plan: PhysicalPlanNode,
    next_need_ordinal: u32,
    settings: &crate::optimizer::options::SessionOptimizerSettings,
    materialize_system_tables: bool,
    effects: &crate::analysis::scalar_effects::ScalarEffectQuery<'_>,
) -> Result<CollectedConnectorInputs, SqlCompileError> {
    let (physical, reads, mut next_need) =
        collect_connector_needs_with_next(plan, next_need_ordinal, settings, effects)?;
    let (physical, system_tables) = super::system_table_completion::collect(
        physical,
        &mut next_need,
        materialize_system_tables,
        effects,
    )?;
    Ok((physical, reads, system_tables))
}

pub(crate) fn collect_connector_needs(
    plan: PhysicalPlanNode,
    next_need_ordinal: u32,
    settings: &crate::optimizer::options::SessionOptimizerSettings,
    effects: &crate::analysis::scalar_effects::ScalarEffectQuery<'_>,
) -> Result<(PhysicalPlanNode, Box<[ConnectorReadNeed]>), SqlCompileError> {
    let (plan, needs, _) =
        collect_connector_needs_with_next(plan, next_need_ordinal, settings, effects)?;
    Ok((plan, needs))
}

fn collect_connector_needs_with_next(
    plan: PhysicalPlanNode,
    mut next_need_ordinal: u32,
    settings: &crate::optimizer::options::SessionOptimizerSettings,
    effects: &crate::analysis::scalar_effects::ScalarEffectQuery<'_>,
) -> Result<(PhysicalPlanNode, Box<[ConnectorReadNeed]>, u32), SqlCompileError> {
    #[derive(Default)]
    struct ScanRequests {
        needs: Vec<ConnectorReadNeed>,
        next: u32,
    }

    impl ScanRequests {
        fn mint(&mut self) -> Result<ConnectorReadOccurrenceId, SqlCompileError> {
            let occurrence = ConnectorReadOccurrenceId::new(self.next);
            self.next = self.next.checked_add(1).ok_or_else(|| {
                SqlCompileError::Compilation("physical scan occurrence overflow".to_string())
            })?;
            Ok(occurrence)
        }
    }

    fn walk(
        plan: PhysicalPlanNode,
        next_need_ordinal: &mut u32,
        requests: &mut ScanRequests,
        demand: Option<row_paths::Demand>,
        settings: &crate::optimizer::options::SessionOptimizerSettings,
        effects: &crate::analysis::scalar_effects::ScalarEffectQuery<'_>,
        work: &mut novarocks_scalar_types::CompileCheckpoints<'_>,
    ) -> Result<PhysicalPlanNode, SqlCompileError> {
        work.step()?;
        let mut demand = row_paths::inputs(&plan, demand, work)?;
        let PhysicalPlanNode {
            kind,
            children,
            output_columns,
            stats,
            probe_runtime_filters,
        } = plan;
        let children = children
            .into_iter()
            .map(|child| {
                walk(
                    child,
                    next_need_ordinal,
                    requests,
                    demand.take(),
                    settings,
                    effects,
                    work,
                )
            })
            .collect::<Result<Vec<_>, _>>()?;
        let kind = match kind {
            crate::planner::physical::PhysicalPlanKind::Scan(scan) => {
                let ScanSource::Sql(source) = &scan.table.source;
                let id = CompileNeedId::new(*next_need_ordinal);
                *next_need_ordinal = next_need_ordinal.checked_add(1).ok_or_else(|| {
                    SqlCompileError::Compilation(
                        "connector completion need identity overflow".to_string(),
                    )
                })?;
                let occurrence = requests.mint()?;
                let relation = connector_relation_need_from_sql_scan(
                    id,
                    novarocks_catalog_types::naming::TableIdentity::new(
                        &source.table.catalog,
                        &source.table.namespace,
                        &source.table.table,
                    ),
                    &source.kind,
                )
                .map_err(|error| SqlCompileError::Compilation(error.to_string()))?;
                let (mut columns, predicate_columns) =
                    connector_columns(&output_columns, &scan, work)?;
                if let Some(demand) = demand
                    && source.selected_relation.is_none()
                {
                    for (output, column) in output_columns.iter().zip(&mut columns) {
                        work.step()?;
                        column.row_paths = demand.paths(output.column_id);
                    }
                }
                let predicates = if settings.connector_static_predicate_pushdown_enabled()
                    && source.selected_relation.is_none()
                    && !matches!(
                        source.kind,
                        crate::planner::table::SqlScanKind::TableFunction
                            | crate::planner::table::SqlScanKind::TableChanges { .. }
                    ) {
                    lower_connector_predicates(&scan, &predicate_columns, effects, work)?
                } else {
                    Box::default()
                };
                let need = ConnectorReadNeed::try_new(
                    id,
                    occurrence,
                    source.binding,
                    relation,
                    columns,
                    predicates,
                    None,
                )
                .map_err(|error| SqlCompileError::Compilation(error.to_string()))?
                .with_dynamic_filters(settings.connector_pushdown_enabled())
                .with_split_samples(source.system_samples());
                let mut need = need;
                if source.selected_relation.is_none() && !scan.predicates.is_empty() {
                    use crate::analysis::{
                        ExprKind,
                        walk::{Visit, walk_expression},
                    };
                    let mut constrained = std::collections::BTreeSet::new();
                    for predicate in &scan.predicates {
                        work.step()?;
                        walk_expression(predicate, &mut |expr| {
                            if let ExprKind::ColumnRef { column_id, .. } = &expr.kind {
                                constrained.insert(*column_id);
                            }
                            Visit::Continue
                        });
                    }
                    need.constraint_columns = output_columns
                        .iter()
                        .enumerate()
                        .filter(|(_, column)| constrained.contains(&column.column_id))
                        .map(|(index, _)| index as u32)
                        .collect();
                }
                need.selected_relation = source.selected_relation.or(source.partition_selection);
                need.remote_operations = source.remote_operations.clone();
                need.estimate_origin = if let Some(derived) = &source.derived_estimate {
                    derived.origin
                } else if source.estimate.is_some() {
                    novarocks_connector_types::relation::EstimateOrigin::Statement
                } else {
                    Default::default()
                };
                requests.needs.push(need);
                crate::planner::physical::PhysicalPlanKind::Scan(
                    scan.finalize_connector_read_occurrence(occurrence)
                        .map_err(SqlCompileError::Compilation)?,
                )
            }
            kind => kind,
        };
        Ok(PhysicalPlanNode {
            kind,
            children,
            output_columns,
            stats,
            probe_runtime_filters,
        })
    }

    let mut work = novarocks_scalar_types::CompileCheckpoints::try_new(
        effects.control,
        novarocks_scalar_types::CompilePhase::ConnectorValidation,
    )?;
    let mut requests = ScanRequests::default();
    let plan = walk(
        plan,
        &mut next_need_ordinal,
        &mut requests,
        None,
        settings,
        effects,
        &mut work,
    )?;
    work.finish()?;
    Ok((plan, requests.needs.into_boxed_slice(), next_need_ordinal))
}

enum ConnectorColumnProjectionError {
    Source(crate::column_value_type::ColumnValueTypeError),
    Control(novarocks_scalar_types::CompileControlError),
}
impl From<crate::column_value_type::ColumnValueTypeError> for ConnectorColumnProjectionError {
    fn from(error: crate::column_value_type::ColumnValueTypeError) -> Self {
        Self::Source(error)
    }
}
impl From<novarocks_scalar_types::ValueTypeError> for ConnectorColumnProjectionError {
    fn from(error: novarocks_scalar_types::ValueTypeError) -> Self {
        Self::Source(error.into())
    }
}
impl ConnectorColumnProjectionError {
    fn into_compile_error(self) -> SqlCompileError {
        match self {
            Self::Control(error) => SqlCompileError::from(error),
            Self::Source(error) => SqlCompileError::Compilation(error.to_string()),
        }
    }
}

pub(super) type ConnectorColumnProjection = (
    Box<[ConnectorReadColumnNeed]>,
    BTreeMap<crate::column_id::ColumnId, ConnectorPredicateColumn>,
);

fn preflight_connector_value_type(
    value_type: &novarocks_scalar_types::FunctionValueType,
    work: &mut novarocks_scalar_types::CompileCheckpoints<'_>,
) -> Result<(), SqlCompileError> {
    use novarocks_functions::KernelFailure;
    novarocks_functions::validate_function_value_type_observed(value_type, work).map_err(|error| {
        match error {
            KernelFailure::Cancelled => SqlCompileError::Cancelled,
            KernelFailure::DeadlineExceeded => SqlCompileError::DeadlineExceeded,
            KernelFailure::ResourceExhausted => SqlCompileError::ResourceExhausted,
            error => SqlCompileError::Compilation(error.to_string()),
        }
    })
}

pub(super) fn connector_columns(
    output_columns: &[crate::analysis::OutputColumn],
    scan: &crate::planner::payload::PlanScanNode,
    work: &mut novarocks_scalar_types::CompileCheckpoints<'_>,
) -> Result<ConnectorColumnProjection, SqlCompileError> {
    let ScanSource::Sql(source) = &scan.table.source;
    let table_changes = matches!(
        source.kind,
        crate::planner::table::SqlScanKind::TableFunction
            | crate::planner::table::SqlScanKind::TableChanges { .. }
    );
    let source_columns = scan
        .table
        .columns
        .iter()
        .chain(&scan.table.iceberg_row_lineage_metadata_columns);
    let mut source_scan_columns = BTreeMap::<_, Vec<_>>::new();
    for (index, column) in scan.columns.iter().enumerate() {
        work.step()?;
        source_scan_columns
            .entry(column.column_id)
            .or_default()
            .push((index, column));
    }
    // A scan names the connector fields it reads, which need not be all of
    // them: a statement rewritten onto a materialized view reads the columns
    // that view was matched for. So each one is found by the name it carries
    // rather than by standing at the field's position.
    let mut source_by_name = BTreeMap::new();
    if !table_changes {
        for column in source_columns {
            work.step()?;
            if source_by_name
                .insert(column.name.as_str(), column)
                .is_some()
            {
                return Err(SqlCompileError::Compilation(format!(
                    "connector schema repeats the column name '{}'",
                    column.name
                )));
            }
        }
    }
    let mut columns = Vec::new();
    let mut predicate_columns = BTreeMap::new();
    for output in output_columns {
        work.step()?;
        if source.selected_relation.is_some() {
            let index = columns.len();
            let logical = scan
                .columns
                .get(index)
                .filter(|c| c.column_id == output.column_id)
                .ok_or_else(|| {
                    SqlCompileError::Compilation("derived connector output order changed".into())
                })?;
            let value_type = logical.value_type.clone();
            if output.value_type != value_type {
                return Err(SqlCompileError::Compilation(
                    "derived connector column type changed".into(),
                ));
            }
            let connector_type = novarocks_connector_types::connector_type_for_value_type(
                &value_type,
            )
            .ok_or_else(|| SqlCompileError::Compilation("unrepresentable derived column".into()))?;
            let ordinal =
                u32::try_from(columns.len()).map_err(|_| SqlCompileError::ResourceExhausted)?;
            columns.push(
                ConnectorReadColumnNeed::try_new(
                    ordinal,
                    format!("field_{index}"),
                    value_type,
                    connector_type,
                )
                .map_err(|e| SqlCompileError::Compilation(e.to_string()))?
                .with_relation_column_index(
                    u32::try_from(index).map_err(|_| SqlCompileError::ResourceExhausted)?,
                ),
            );
            continue;
        }
        let matches = source_scan_columns.get(&output.column_id).ok_or_else(|| {
            SqlCompileError::Compilation(format!(
                "scan output column id {} has no exact source-column binding",
                output.column_id,
            ))
        })?;
        if matches.len() != 1 {
            return Err(SqlCompileError::Compilation(format!(
                "scan output column id {} repeats its source-column binding",
                output.column_id,
            )));
        }
        let (index, logical) = matches[0];
        if logical.is_internal && source.row_count_column.as_deref() == Some(logical.name.as_str())
        {
            let ty = novarocks_scalar_types::FunctionValueType::new(
                arrow::datatypes::DataType::Int32,
                false,
            );
            if output.value_type != ty || logical.value_type != ty || output.name != logical.name {
                return Err(SqlCompileError::Compilation(
                    "Invalid row count projection".into(),
                ));
            }
            let mut need = ConnectorReadColumnNeed::try_new(
                u32::try_from(columns.len()).map_err(|_| SqlCompileError::ResourceExhausted)?,
                logical.name.clone(),
                ty,
                novarocks_connector_types::ConnectorValueType::Integer,
            )
            .map_err(|e| SqlCompileError::Compilation(e.to_string()))?;
            need.row_count = true;
            columns.push(need);
            continue;
        }
        let source = if table_changes {
            scan.table.columns.get(index)
        } else {
            source_by_name.get(logical.name.as_str()).copied()
        }
        .ok_or_else(|| {
            SqlCompileError::Compilation(format!(
                "scan source column '{}' is not a field of the connector schema",
                logical.name
            ))
        })?;
        let source_value_type = source
            .declared_value_type_observed(|| {
                work.step().map_err(ConnectorColumnProjectionError::Control)
            })
            .map_err(ConnectorColumnProjectionError::into_compile_error)?;
        // Validate the three complete execution types before comparing them.
        // Independent connector attributes do not establish execution identity.
        for value_type in [&source_value_type, &logical.value_type, &output.value_type] {
            preflight_connector_value_type(value_type, work)?;
        }
        if logical.name != source.name
            || !logical
                .value_type
                .exactly_equals_observed(&source_value_type, || {
                    work.step().map_err(ConnectorColumnProjectionError::Control)
                })
                .map_err(ConnectorColumnProjectionError::into_compile_error)?
            || output.name != source.name
            || !output
                .value_type
                .exactly_equals_observed(&source_value_type, || {
                    work.step().map_err(ConnectorColumnProjectionError::Control)
                })
                .map_err(ConnectorColumnProjectionError::into_compile_error)?
        {
            return Err(SqlCompileError::Compilation(format!(
                "scan output '{}' differs from its exact connector schema column",
                output.name
            )));
        }
        let connector_type =
            novarocks_connector_types::connector_type_for_value_type(&source_value_type)
                .ok_or_else(|| {
                    SqlCompileError::Compilation(format!(
                        "scan output '{}' has no exact connector value type",
                        output.name,
                    ))
                })?;
        let ordinal = u32::try_from(columns.len()).map_err(|_| {
            SqlCompileError::Compilation("connector projection exceeds u32".to_string())
        })?;
        let mut need = ConnectorReadColumnNeed::try_new(
            ordinal,
            source.name.clone(),
            source_value_type,
            connector_type,
        )
        .map_err(|error| SqlCompileError::Compilation(error.to_string()))?;
        if table_changes {
            let index = u32::try_from(index).map_err(|_| {
                SqlCompileError::Compilation("Table function column index exceeds u32".into())
            })?;
            need = need.with_relation_column_index(index);
        }
        columns.push(need);
        if predicate_columns
            .insert(
                output.column_id,
                ConnectorPredicateColumn {
                    ordinal,
                    value_type: connector_type,
                },
            )
            .is_some()
        {
            return Err(SqlCompileError::Compilation(format!(
                "scan output column id {} is repeated in the connector projection",
                output.column_id
            )));
        }
    }
    Ok((columns.into_boxed_slice(), predicate_columns))
}

pub(super) fn resume_connector_inputs(
    mut state: SqlConnectorReadCompletionState,
    facts: Box<[ConnectorReadFact]>,
    system_facts: Box<[super::completion::SystemTableSnapshotFact]>,
    control: &SqlCompileControl,
) -> Result<CompilerStep, SqlCompileError> {
    super::system_table_completion::install(
        &mut state.physical,
        &state.system_needs,
        system_facts,
        control,
    )?;
    resume_connector_read(state, facts, control)
}

pub(super) fn resume_connector_read(
    state: SqlConnectorReadCompletionState,
    facts: Box<[ConnectorReadFact]>,
    control: &SqlCompileControl,
) -> Result<CompilerStep, SqlCompileError> {
    control.check()?;
    let expected = state
        .needs
        .iter()
        .map(|need| (need.id(), (need.binding(), need.occurrence())))
        .collect::<BTreeMap<_, _>>();
    for fact in &facts {
        if expected.get(&fact.id()).copied() != Some((fact.binding(), fact.occurrence())) {
            return Err(SqlCompileError::Compilation(format!(
                "connector completion fact {} does not match the requested binding and occurrence",
                fact.id().get()
            )));
        }
    }
    if state.common.display_intent == SqlDisplayIntent::Io {
        let effects = crate::analysis::scalar_effects::ScalarEffectQuery {
            functions: Some(state.common.functions.as_ref()),
            control,
        };
        return super::IoFacts::collect(
            &state.physical,
            FinalizedConnectorReadSet::try_from_facts(facts.into_vec())?,
            state.reader_filters.as_deref(),
            &effects,
            control,
        )
        .map(Box::new)
        .map(CompilerStep::Io);
    }
    let mut display = if matches!(
        state.common.display_intent,
        SqlDisplayIntent::Explain { .. }
    ) && !state.needs.is_empty()
    {
        vec![super::SqlDisplayAnnotation::for_connector_filters(
            state.needs,
            &facts,
            control,
        )?]
    } else {
        Vec::new()
    };
    let reads = FinalizedConnectorReadSet::try_from_facts(facts.into_vec())?;
    let mut json = (state.common.display_intent == SqlDisplayIntent::DistributedJson)
        .then(crate::explain::distributed_json::facts::Facts::default);
    let draft = crate::planner::distributed::build::lower_final_physical_plan_with_root_semantics(
        &state.physical,
        state.common.version,
        state.common.dop_domain.domain,
        Some(reads),
        state.root_semantics,
        state.common.functions,
        Arc::clone(&state.common.sealed_functions),
        state.common.constant_policy,
        control,
        json.as_mut(),
    )
    .map_err(SqlCompileError::from)?
    .with_policy_applied(state.common.policy_applied);
    display.extend(json.map(super::SqlDisplayAnnotation::distributed));
    Ok(CompilerStep::ready(
        state.common.version,
        draft,
        state.common.display_intent,
        display,
    ))
}

#[cfg(test)]
mod tests;

#[cfg(test)]
pub(crate) use tests::complete_with_catalog_for_test;

#[cfg(test)]
pub(crate) fn compile_authored_aggregate_for_test(
    authors: std::sync::Arc<novarocks_functions::PureEngineFunctionCatalog>,
    sql: &str,
) -> super::SqlAuthoredPhysicalPlan {
    // Give Partial aggregation room to reduce the input even when every
    // intermediate aggregate column contributes to the exchanged width.
    tests::complete_with_exact_statistics(authors, sql, SqlCompileIntent::Query, 13_000).into_plan()
}
