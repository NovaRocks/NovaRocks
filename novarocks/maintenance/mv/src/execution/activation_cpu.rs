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

//! Closed pure turns of the original MV write activation.
//! Actual catalog, statistics and read observations stay in the async driver.

use super::refresh_preparation::io_gate::{connector_error, contract_error};
use crate::domain::application::MvApplicationError;
use crate::domain::iceberg_refresh::async_preparation::private_aggregate_refresh::{
    AggregateScopedRepairKind, AppendOnlyAggregateKind,
};
use crate::execution::write::PreparedMvWriteAssembly;
use crate::execution::write::PreparedMvWriteParts;
use novarocks_connector_api::connector::StatisticsRequiredAggregation;
use novarocks_connector_types::WriteTargetOrdinal;
use novarocks_query::preparation::attempt_access::FrozenConnectorReadAccess;
use novarocks_query::preparation::package_freeze::CompiledPackageCarrier;
use novarocks_query::preparation::{CompletedPhysicalPlanCandidate, FinalPlanRuntimeAccess};
use novarocks_sql::{
    compiler::{
        ConnectorReadFact, ConnectorReadNeed, OptimizerWorkerCount, SessionOptimizerSettings,
        SqlCapturedCatalog, SqlCompileControl, SqlCompileError, SqlImvPlanningInput,
        SqlImvRewriteSnapshotHandle,
    },
    planning::{
        dml::{
            DmlChangeStreamCompletion, DmlChangeStreamRoute, DmlChangeStreamStatisticsTarget,
            DmlStatisticsSnapshot, DmlWriteCompletion, DmlWritePlanInput,
        },
        mv::first_refresh::*,
    },
};
use novarocks_table_write::write_session::ConnectorWriteSession;
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, Ordering},
};

/// Only captured SQL values and the immutable function catalog are reachable
/// from analysis. No application catalog loader can be smuggled into this type.
pub(crate) struct MvWriteAnalysisContext {
    pub(crate) sql_semantics: novarocks_sql::sql_mode::SqlSemanticSettings,
    pub(crate) catalog: SqlCapturedCatalog,
    pub(crate) functions: Arc<novarocks_functions::EngineFunctionCatalog>,
    pub(crate) sealed_functions: Arc<novarocks_functions::PureEngineFunctionCatalog>,
    pub(crate) constant_policy: novarocks_functions::ConstantValidation,
    pub(crate) control: SqlCompileControl,
    pub(crate) current_catalog: Option<String>,
    pub(crate) current_database: String,
    pub(crate) settings: SessionOptimizerSettings,
}

pub(crate) enum MvWriteAnalysisInput {
    AggregateDelta {
        source: Box<SqlMvFirstRefreshArtifact>,
        target: novarocks_sql::compiler::SqlMvContentApplyTarget,
        mode: AggregateDeltaAnalysis,
        context: Box<MvWriteAnalysisContext>,
        routes: Vec<DmlChangeStreamRoute>,
        statistics_targets: Vec<DmlChangeStreamStatisticsTarget>,
    },
    FirstSql {
        capacity: Option<novarocks_query::admitted_query_context::QueryResultCapacityBinding>,
        source: Box<SqlMvFirstRefreshArtifact>,
        context: MvWriteAnalysisContext,
        sink: DmlWritePlanInput,
        required: Vec<StatisticsRequiredAggregation>,
        ordinal: WriteTargetOrdinal,
    },
    FirstJoin {
        query: Box<novarocks_sql_parser::ast::Query>,
        rewrite: SqlImvRewriteSnapshotHandle,
        root_hash_column: String,
        context: MvWriteAnalysisContext,
        sink: DmlWritePlanInput,
        required: Vec<StatisticsRequiredAggregation>,
        ordinal: WriteTargetOrdinal,
    },
    IncrementalCanonical {
        query: Box<novarocks_sql_parser::ast::Query>,
        rewrite: SqlImvPlanningInput,
        mode: SqlMvIncrementalWriteMode,
        context: MvWriteAnalysisContext,
        routes: Vec<DmlChangeStreamRoute>,
        statistics_targets: Vec<DmlChangeStreamStatisticsTarget>,
    },
    IncrementalJoin {
        query: Box<novarocks_sql_parser::ast::Query>,
        rewrite: SqlImvRewriteSnapshotHandle,
        join_mode: SqlMvJoinIncrementalRefreshMode,
        mode: SqlMvIncrementalWriteMode,
        context: MvWriteAnalysisContext,
        routes: Vec<DmlChangeStreamRoute>,
        statistics_targets: Vec<DmlChangeStreamStatisticsTarget>,
    },
}

pub(crate) enum AggregateDeltaAnalysis {
    Result,
    StateWindow {
        table: novarocks_catalog_types::naming::TableIdentity,
        from: i64,
        to: i64,
    },
    StateJoin(Vec<SqlMvPrivateAggregateSourceWindow>),
    StateUnion(Vec<SqlMvPrivateAggregateBranchWindow>),
    StateFanIn(Vec<SqlMvPrivateAggregateSourceWindow>),
    StateJoinDistinctRepair(Vec<SqlMvPrivateAggregateSourceWindow>),
    StateScopedRepair {
        window: SqlMvPrivateAggregateSourceWindow,
        sliced_to: Option<SqlMvPartitionSourceBinding>,
        kind: AggregateScopedRepairKind,
        facts: novarocks_connector_api::connector::ConnectorChangeWindowFacts,
    },
    StateAppendOnly {
        window: SqlMvPrivateAggregateSourceWindow,
        facts: novarocks_connector_api::connector::ConnectorChangeWindowFacts,
        kind: AppendOnlyAggregateKind,
    },
    StatePartition {
        source_slices: Vec<SqlMvPartitionSourceBinding>,
        group_key_ordinals: Vec<usize>,
        affected: novarocks_connector_types::ConnectorExactSourcePartitionSlice,
    },
}

pub(crate) enum MvWriteAnalysis {
    First(
        SqlMvFirstRefreshAnalyzed,
        Vec<StatisticsRequiredAggregation>,
        WriteTargetOrdinal,
    ),
    FirstJoin(
        SqlMvJoinFirstRefreshAnalyzed,
        Vec<StatisticsRequiredAggregation>,
        WriteTargetOrdinal,
    ),
    AggregateDelta(
        SqlMvIncrementalRefreshAnalyzed,
        Vec<DmlChangeStreamStatisticsTarget>,
    ),
    Incremental(
        SqlMvIncrementalRefreshAnalyzed,
        Vec<DmlChangeStreamStatisticsTarget>,
    ),
    IncrementalJoin(
        SqlMvJoinIncrementalRefreshAnalyzed,
        Vec<DmlChangeStreamStatisticsTarget>,
    ),
}

impl MvWriteAnalysisInput {
    fn analyze(self) -> Result<MvWriteAnalysis, SqlCompileError> {
        use novarocks_sql::compiler::SqlPlanningEnvironment::Distributed;
        match self {
            Self::AggregateDelta {
                source,
                target,
                mode,
                context: c,
                routes,
                statistics_targets,
            } => {
                let control = c.control.clone();
                let context = SqlMvPrivateAggregateWindowAnalyzeContext {
                    current_catalog: c.current_catalog,
                    current_database: c.current_database,
                    optimizer_settings: c.settings,
                    environment: Distributed,
                    catalog: &c.catalog,
                    functions: c.functions.as_ref(),
                    sealed_functions: c.sealed_functions,
                    constant_policy: c.constant_policy,
                    control: c.control,
                };
                let source = *source;
                let analyzed = match mode {
                    AggregateDeltaAnalysis::StateWindow { table, from, to } => {
                        analyze_private_aggregate_state_incremental(
                            source, &table, from, to, &target, routes, context,
                        )?
                    }
                    AggregateDeltaAnalysis::StateJoin(windows) => {
                        analyze_private_aggregate_state_join_incremental(
                            source, &windows, &target, routes, context,
                        )?
                    }
                    AggregateDeltaAnalysis::StateUnion(windows) => {
                        analyze_private_aggregate_state_union_incremental(
                            source, windows, &target, routes, context,
                        )?
                    }
                    AggregateDeltaAnalysis::StateFanIn(windows) => {
                        analyze_private_aggregate_state_fan_in_incremental(
                            source, &windows, &target, routes, context,
                        )?
                    }
                    AggregateDeltaAnalysis::StateJoinDistinctRepair(windows) => {
                        analyze_private_aggregate_distinct_join_repair(
                            source, &windows, &target, routes, context,
                        )?
                    }
                    AggregateDeltaAnalysis::StateScopedRepair {
                        window,
                        sliced_to,
                        kind,
                        facts,
                    } => match kind {
                        AggregateScopedRepairKind::Distinct => {
                            analyze_private_aggregate_distinct_repair(
                                source,
                                &window,
                                sliced_to.as_ref(),
                                &target,
                                routes,
                                context,
                            )
                        }
                        AggregateScopedRepairKind::IntegralExtrema => {
                            analyze_private_aggregate_scoped_extrema(
                                source,
                                &window,
                                &facts,
                                sliced_to.as_ref(),
                                &target,
                                routes,
                                context,
                            )
                        }
                        AggregateScopedRepairKind::BigintAverage => {
                            analyze_private_aggregate_scoped_bigint_average(
                                source,
                                &window,
                                sliced_to.as_ref(),
                                &target,
                                routes,
                                context,
                            )
                        }
                        AggregateScopedRepairKind::Sketch => {
                            analyze_private_aggregate_scoped_sketch(
                                source,
                                &window,
                                &facts,
                                sliced_to.as_ref(),
                                &target,
                                routes,
                                context,
                            )
                        }
                    }?,
                    AggregateDeltaAnalysis::StateAppendOnly {
                        window,
                        facts,
                        kind,
                    } => match kind {
                        AppendOnlyAggregateKind::Extrema => {
                            analyze_private_aggregate_state_append_only_extrema(
                                source, &window, &facts, &target, routes, context,
                            )
                        }
                        AppendOnlyAggregateKind::Sketch => {
                            analyze_private_aggregate_state_append_only_sketch(
                                source, &window, &facts, &target, routes, context,
                            )
                        }
                    }?,
                    AggregateDeltaAnalysis::StatePartition {
                        source_slices,
                        group_key_ordinals,
                        affected,
                    } => analyze_private_aggregate_partition_replace(
                        source,
                        SqlMvPrivateAggregatePartitionReplaceInput {
                            source_slices: &source_slices,
                            state_target: &target,
                            group_key_ordinals: &group_key_ordinals,
                            affected: &affected,
                            routes,
                        },
                        context,
                    )?,
                    AggregateDeltaAnalysis::Result => {
                        let analyzed = analyze_private_aggregate_result_window(source, context)?;
                        analyze_mv_preweighted_content_change_stream(
                            analyzed, &target, routes, &control,
                        )?
                    }
                };
                Ok(MvWriteAnalysis::AggregateDelta(
                    analyzed,
                    statistics_targets,
                ))
            }
            Self::FirstSql {
                capacity,
                source,
                context: c,
                sink,
                required,
                ordinal,
            } => {
                let analyzed = analyze_mv_first_refresh_connector_write(
                    *source,
                    SqlMvFirstRefreshAnalyzeContext {
                        sql_semantics: c.sql_semantics,
                        current_catalog: c.current_catalog,
                        current_database: c.current_database,
                        optimizer_settings: c.settings,
                        environment: Distributed,
                        catalog: &c.catalog,
                        functions: c.functions.as_ref(),
                        sealed_functions: Arc::clone(&c.sealed_functions),
                        constant_policy: c.constant_policy,
                        control: c.control,
                        sink,
                    },
                    |needs| {
                        novarocks_query::planning_cpu::RelationArgumentsInput::for_write(
                            c.sealed_functions,
                            c.constant_policy,
                            capacity,
                            needs,
                        )
                    },
                )?;
                Ok(MvWriteAnalysis::First(analyzed, required, ordinal))
            }
            Self::FirstJoin {
                query,
                rewrite,
                root_hash_column,
                context: c,
                sink,
                required,
                ordinal,
            } => {
                let analyzed = analyze_join_first_refresh_connector_write(
                    SqlMvJoinFirstRefreshAnalyzeContext {
                        canonical_query: query,
                        rewrite_snapshot: rewrite,
                        expected_root_hash_column: root_hash_column,
                        current_catalog: c.current_catalog,
                        current_database: c.current_database,
                        optimizer_settings: c.settings,
                        environment: Distributed,
                        catalog: &c.catalog,
                        functions: c.functions.as_ref(),
                        sealed_functions: Arc::clone(&c.sealed_functions),
                        constant_policy: c.constant_policy,
                        control: c.control,
                        sink,
                    },
                )?;
                Ok(MvWriteAnalysis::FirstJoin(analyzed, required, ordinal))
            }
            Self::IncrementalCanonical {
                query,
                rewrite,
                mode,
                context: c,
                routes,
                statistics_targets,
            } => {
                let analyzed = analyze_mv_incremental_refresh_change_stream(
                    SqlMvIncrementalRefreshAnalyzeContext {
                        canonical_query: query,
                        imv_rewrite: rewrite,
                        write_mode: mode,
                        routes,
                        current_catalog: c.current_catalog,
                        current_database: c.current_database,
                        environment: Distributed,
                        catalog: &c.catalog,
                        functions: c.functions.as_ref(),
                        sealed_functions: Arc::clone(&c.sealed_functions),
                        constant_policy: c.constant_policy,
                        control: c.control,
                    },
                )?;
                Ok(MvWriteAnalysis::Incremental(analyzed, statistics_targets))
            }
            Self::IncrementalJoin {
                query,
                rewrite,
                join_mode,
                mode,
                context: c,
                routes,
                statistics_targets,
            } => {
                let analyzed = analyze_join_incremental_refresh_change_stream(
                    SqlMvJoinIncrementalRefreshAnalyzeContext {
                        canonical_query: query,
                        rewrite_snapshot: rewrite,
                        join_mode,
                        write_mode: mode,
                        routes,
                        current_catalog: c.current_catalog,
                        current_database: c.current_database,
                        optimizer_settings: c.settings,
                        environment: Distributed,
                        catalog: &c.catalog,
                        functions: c.functions.as_ref(),
                        sealed_functions: Arc::clone(&c.sealed_functions),
                        constant_policy: c.constant_policy,
                        control: c.control,
                    },
                )?;
                Ok(MvWriteAnalysis::IncrementalJoin(
                    analyzed,
                    statistics_targets,
                ))
            }
        }
    }
}

#[expect(
    clippy::large_enum_variant,
    reason = "The original supervised planning state retains its SQL continuation inline."
)]
pub(crate) enum MvWriteContinuation {
    First(DmlWriteCompletion),
    Incremental(DmlChangeStreamCompletion),
}

pub(crate) struct MvWriteConnectorNeeds {
    pub(crate) continuation: MvWriteContinuation,
    pub(crate) needs: Box<[ConnectorReadNeed]>,
}

impl MvWriteAnalysis {
    fn optimize(
        self,
        statistics: &DmlStatisticsSnapshot,
        workers: OptimizerWorkerCount,
        control: SqlCompileControl,
    ) -> Result<MvWriteConnectorNeeds, SqlCompileError> {
        let pipeline_dop = novarocks_query::preparation::contract::completed_plan_dop_domain(None)?;
        let (continuation, needs) = match self {
            Self::First(analyzed, required, ordinal) => {
                let (completion, needs) = begin_final_mv_first_refresh_connector_write_plan(
                    analyzed,
                    statistics,
                    workers,
                    control,
                    &required,
                    ordinal,
                    pipeline_dop,
                )?;
                (MvWriteContinuation::First(completion), needs)
            }
            Self::FirstJoin(analyzed, required, ordinal) => {
                let (completion, needs) = begin_final_join_first_refresh_connector_write_plan(
                    analyzed,
                    statistics,
                    workers,
                    control,
                    &required,
                    ordinal,
                    pipeline_dop,
                )?;
                (MvWriteContinuation::First(completion), needs)
            }
            Self::AggregateDelta(analyzed, targets) => {
                let (completion, needs) = begin_final_mv_incremental_refresh_change_stream(
                    analyzed,
                    statistics,
                    workers,
                    control,
                    targets,
                    novarocks_sql::planning::dml::DmlWritePlanShape::Dataflow,
                    pipeline_dop,
                )?;
                (MvWriteContinuation::Incremental(completion), needs)
            }
            // The next two change streams are planned under fixed settings that
            // do not follow the statement's worker count.
            Self::Incremental(analyzed, targets) => {
                let (completion, needs) = begin_final_mv_incremental_refresh_change_stream(
                    analyzed,
                    statistics,
                    OptimizerWorkerCount::UNKNOWN,
                    control,
                    targets,
                    novarocks_sql::planning::dml::DmlWritePlanShape::Dataflow,
                    pipeline_dop,
                )?;
                (MvWriteContinuation::Incremental(completion), needs)
            }
            Self::IncrementalJoin(analyzed, targets) => {
                let (completion, needs) = begin_final_join_incremental_refresh_change_stream(
                    analyzed,
                    statistics,
                    OptimizerWorkerCount::UNKNOWN,
                    control,
                    targets,
                    novarocks_sql::planning::dml::DmlWritePlanShape::Dataflow,
                    pipeline_dop,
                )?;
                (MvWriteContinuation::Incremental(completion), needs)
            }
        };
        Ok(MvWriteConnectorNeeds {
            continuation,
            needs,
        })
    }
}

pub(crate) struct MvWriteFinishInput {
    pub(crate) statement: novarocks_query::preparation::physical_encoding::StatementEncoding,
    pub(crate) continuation: Option<MvWriteContinuation>,
    pub(crate) facts: Option<Vec<ConnectorReadFact>>,
    pub(crate) access: Option<FinalPlanRuntimeAccess<FrozenConnectorReadAccess>>,
    pub(crate) session: Arc<ConnectorWriteSession>,
    pub(crate) carrier: CompiledPackageCarrier,
    pub(crate) options: novarocks_execution_types::query_options::QueryOptions,
    pub(crate) control: SqlCompileControl,
}
fn finalized_write_targets(
    session: &ConnectorWriteSession,
) -> Result<novarocks_sql::planning::dml::DmlFinalizedWriteTargetSet, MvApplicationError> {
    use novarocks_sql::planning::dml::{DmlFinalizedWriteTarget, DmlFinalizedWriteTargetSet};
    DmlFinalizedWriteTargetSet::try_new(
        session
            .targets()
            .iter()
            .map(|target| {
                Ok(DmlFinalizedWriteTarget {
                    ordinal: target.ordinal(),
                    handle: session
                        .writer_payload(target.ordinal())
                        .map_err(connector_error)?,
                })
            })
            .collect::<Result<Vec<_>, MvApplicationError>>()?,
    )
    .map_err(contract_error)
}
impl MvWriteFinishInput {
    fn finish(&mut self) -> Result<PreparedMvWriteParts, MvApplicationError> {
        let targets = finalized_write_targets(&self.session)?;
        let version = novarocks_query::preparation::physical_encoding::mint_plan_version();
        let reads = novarocks_sql::planning::dml::DmlFinalizedConnectorReadSet::try_new(
            self.facts.take().expect("original read facts"),
        )
        .map_err(contract_error)?;
        let plan = match self
            .continuation
            .take()
            .expect("original MV SQL continuation")
        {
            MvWriteContinuation::First(completion) => completion
                .finish(version, reads, targets, &self.control)
                .map_err(MvApplicationError::from_compile)?,
            MvWriteContinuation::Incremental(completion) => {
                completion
                    .finish(version, reads, targets, &self.control)
                    .map_err(MvApplicationError::from_compile)?
                    .into_parts()
                    .0
            }
        };
        let candidate = CompletedPhysicalPlanCandidate::for_sql_program(plan, &self.control)
            .and_then(|candidate| {
                candidate.freeze_root_output(
                    novarocks_result_types::FrozenRootOutput::InternalFacts(
                        novarocks_result_types::InternalResultDomain::PreparedWriteCommitV1,
                    ),
                )
            })
            .map_err(|error| {
                use novarocks_query::preparation::FinalPlanCompletionError as E;
                let compile = match error {
                    E::Cancelled { .. } => SqlCompileError::Cancelled,
                    E::DeadlineExceeded => SqlCompileError::DeadlineExceeded,
                    E::ResourceExhausted => SqlCompileError::ResourceExhausted,
                    E::Source { source } => SqlCompileError::CompilationSource(source),
                    E::Analyze { error } => SqlCompileError::Analyze(error),
                    error => return contract_error(error.to_string()),
                };
                MvApplicationError::from_compile(compile)
            })?;
        // Encoding and exact mapping checks borrow the original capabilities.
        // No Connector generation or read Source moves onto the worker stack.
        let access = self.access.as_ref().expect("original MV read access");
        let encoded =
            novarocks_query::preparation::physical_encoding::encode_completed_write_plan_borrowed(
                candidate,
                access,
                &self.carrier,
                &novarocks_query::preparation::physical_encoding::WriteTargetFacts {
                    session: self.session.as_ref(),
                },
                &self.control,
                &self.statement,
            )
            .map_err(crate::execution::write::encode_compile_error)
            .map_err(MvApplicationError::from_compile)?;
        let encoded = encoded
            .prepare_access(access)
            .map_err(crate::execution::write::encode_compile_error)
            .map_err(MvApplicationError::from_compile)?;
        PreparedMvWriteParts::try_new(encoded, version, Some(self.options.clone()))
            .map_err(contract_error)
    }
}

/// This closed turn only binds the original publication documents. It is
/// neither a dispatch mark nor proof of commit or physical CPU exit.
#[derive(Clone, Copy)]
pub(crate) enum MvWritePublicationInputKind {
    Data,
    MetadataOnly,
}

pub(crate) struct MvWritePreparePublicationInput {
    pub(crate) session: Arc<ConnectorWriteSession>,
    pub(crate) intent: crate::publication::MvRefreshPublicationIntent,
    pub(crate) admitted: Arc<crate::domain::staged_create::AdmittedMvDataPublication>,
    pub(crate) context: novarocks_connector_api::connector::ConnectorRequestContext,
    pub(crate) kind: MvWritePublicationInputKind,
}

impl MvWritePreparePublicationInput {
    fn prepare(&self) -> Result<(), MvApplicationError> {
        use novarocks_connector_api::connector::write_stack::ConnectorWriteRowChange;

        let metadata_only = matches!(self.kind, MvWritePublicationInputKind::MetadataOnly);
        let change = self
            .session
            .received_mv_row_change(metadata_only, &self.context)
            .map_err(connector_error)?
            .ok_or_else(|| contract_error("MV writer omitted the exact logical row change"))?;
        let change = match (self.admitted.partition_removal(), change) {
            (Some(removal), ConnectorWriteRowChange::Replace(inserted)) => {
                ConnectorWriteRowChange::Delta {
                    inserted,
                    deleted: removal.removed_rows(),
                }
            }
            (Some(_), ConnectorWriteRowChange::Delta { .. }) => {
                return Err(contract_error(
                    "MV partition replacement did not produce a full slice",
                ));
            }
            (None, change) => change,
        };
        let command_rows =
            match change {
                ConnectorWriteRowChange::Replace(inserted) => inserted,
                ConnectorWriteRowChange::Delta { inserted, deleted } => inserted
                    .checked_add(deleted)
                    .ok_or_else(|| contract_error("MV command count overflow"))?,
            };
        let rows = change
            .apply(self.admitted.previous_logical_rows())
            .map_err(connector_error)?;
        crate::bind_publication_documents(
            &self.intent,
            self.admitted.as_ref(),
            self.session.as_ref(),
            rows,
        )?;
        self.session
            .freeze_mv_command_rows(command_rows)
            .map_err(connector_error)
    }
}

#[expect(
    clippy::large_enum_variant,
    reason = "The complete request belongs to the original Arc-backed activation Body and its loan; inline variants avoid an additional variant allocation."
)]
pub(crate) enum MvWriteActivationRequest {
    Analyze(Option<MvWriteAnalysisInput>),
    Optimize {
        analysis: Option<MvWriteAnalysis>,
        statistics: DmlStatisticsSnapshot,
        workers: OptimizerWorkerCount,
        control: SqlCompileControl,
    },
    InstallSnapshots {
        needs: Option<Box<MvWriteConnectorNeeds>>,
        facts: Option<Box<[novarocks_sql::compiler::SystemTableSnapshotFact]>>,
        control: SqlCompileControl,
    },
    Finish(MvWriteFinishInput),
    PreparePublication(MvWritePreparePublicationInput),
    Create(super::create_publication::CreatePublicationInput),
}
pub(crate) enum MvWriteActivationOutput {
    Analyzed(Box<MvWriteAnalysis>),
    ConnectorNeeds(Box<MvWriteConnectorNeeds>),
    Static(Box<PreparedMvWriteParts>),
    PublicationPrepared,
    Create(Box<super::create_publication::CreatePublicationOutput>),
}
struct Body {
    request: MvWriteActivationRequest,
    result: Option<Result<MvWriteActivationOutput, MvApplicationError>>,
    started: bool,
}
pub(crate) struct MvWriteActivationOriginal {
    /// Pays for a turn run in one of its planning segments.
    statement: Option<novarocks_query::cancellation::QueryCancellationView>,
    body: Mutex<Option<Body>>,
    in_foreign: AtomicBool,
}
struct BodyLoan<'a> {
    original: &'a MvWriteActivationOriginal,
    body: Option<Body>,
}
impl Drop for BodyLoan<'_> {
    fn drop(&mut self) {
        let mut target = self.original.body.lock().unwrap_or_else(|p| p.into_inner());
        assert!(target.is_none(), "one original MV activation CPU loan");
        *target = self.body.take();
    }
}
impl MvWriteActivationOriginal {
    pub(crate) fn new(request: MvWriteActivationRequest) -> Arc<Self> {
        Self::build(request, None)
    }

    pub(crate) fn planning(
        request: MvWriteActivationRequest,
        statement: &novarocks_query::cancellation::QueryCancellationView,
    ) -> Arc<Self> {
        Self::build(request, Some(statement.clone()))
    }

    fn build(
        request: MvWriteActivationRequest,
        statement: Option<novarocks_query::cancellation::QueryCancellationView>,
    ) -> Arc<Self> {
        Arc::new(Self {
            statement,
            body: Mutex::new(Some(Body {
                request,
                result: None,
                started: false,
            })),
            in_foreign: AtomicBool::new(false),
        })
    }
    /// Only the closed CPU factory calls this, with the original physical grant.
    /// A panic restores the same body and leaves the poison fact set; the outer
    /// original CPU job retains its raw failure and actual-exit evidence.
    pub(crate) fn run_once(&self) {
        if self.in_foreign.swap(true, Ordering::AcqRel) {
            return;
        }
        let _cpu = self
            .statement
            .as_ref()
            .and_then(|statement| statement.charge_planning_cpu());
        let body = self.body.lock().unwrap_or_else(|p| p.into_inner()).take();
        let mut loan = BodyLoan {
            original: self,
            body,
        };
        let body = loan.body.as_mut().expect("original MV activation CPU body");
        assert!(!body.started, "one original MV activation CPU turn");
        body.started = true;
        let result = match &mut body.request {
            MvWriteActivationRequest::Analyze(input) => input
                .take()
                .expect("original MV analysis input")
                .analyze()
                .map_err(MvApplicationError::from_compile)
                .map(|analysis| MvWriteActivationOutput::Analyzed(Box::new(analysis))),
            MvWriteActivationRequest::Optimize {
                analysis,
                statistics,
                workers,
                control,
            } => analysis
                .take()
                .expect("original MV analyzed input")
                .optimize(statistics, *workers, control.clone())
                .map_err(MvApplicationError::from_compile)
                .map(|needs| MvWriteActivationOutput::ConnectorNeeds(Box::new(needs))),
            MvWriteActivationRequest::InstallSnapshots {
                needs,
                facts,
                control,
            } => {
                let mut needs = needs
                    .take()
                    .expect("original MV system snapshot continuation");
                let MvWriteContinuation::First(completion) = &mut needs.continuation else {
                    unreachable!("MV system tables require a complete write");
                };
                completion
                    .install_system_tables(
                        facts.take().expect("original MV system snapshots"),
                        control,
                    )
                    .map_err(MvApplicationError::from_compile)
                    .map(|()| MvWriteActivationOutput::ConnectorNeeds(needs))
            }
            MvWriteActivationRequest::Finish(input) => input
                .finish()
                .map(|parts| MvWriteActivationOutput::Static(Box::new(parts))),
            MvWriteActivationRequest::PreparePublication(input) => input
                .prepare()
                .map(|()| MvWriteActivationOutput::PublicationPrepared),
            MvWriteActivationRequest::Create(input) => input
                .run()
                .map(|output| MvWriteActivationOutput::Create(Box::new(output))),
        };
        body.result = Some(result);
        drop(loan);
        self.in_foreign.store(false, Ordering::Release);
    }
    pub(crate) fn foreign_exit_unproven(&self) -> bool {
        self.in_foreign.load(Ordering::Acquire)
    }

    /// Called after the original CPU receipt and forwarder have really closed.
    /// Every fallible encode/mapping/description check completed while access
    /// was borrowed; this receiving step performs only the original move.
    pub(crate) fn take_assembly_in(
        &self,
        target: &mut Option<PreparedMvWriteAssembly>,
    ) -> Result<(), &'static str> {
        if target.is_some() {
            return Err("MV assembly receiver is occupied");
        }
        if self.foreign_exit_unproven() {
            return Err("original MV activation turn is unproven");
        }
        let body = self.body.lock().unwrap_or_else(|p| p.into_inner()).take();
        let mut loan = BodyLoan {
            original: self,
            body,
        };
        let body = loan
            .body
            .as_mut()
            .ok_or("original MV activation body is borrowed")?;
        if !matches!(&body.result, Some(Ok(MvWriteActivationOutput::Static(_)))) {
            return Err("MV activation has no prepared static plan");
        }
        let MvWriteActivationRequest::Finish(input) = &mut body.request else {
            return Err("MV static plan has a foreign original input");
        };
        if input.access.is_none() {
            return Err("MV original read access was already received");
        }
        let Some(Ok(MvWriteActivationOutput::Static(parts))) = body.result.take() else {
            unreachable!()
        };
        *target = Some(parts.bind_access(input.access.take().unwrap(), Arc::clone(&input.session)));
        Ok(())
    }
    /// A failed finalization leaves the unique original access in this same
    /// Source. The caller receives the typed error only after CPU actual exit.
    pub(crate) fn take_failure_in(
        &self,
        target: &mut Option<MvApplicationError>,
    ) -> Result<bool, &'static str> {
        if target.is_some() {
            return Err("MV failure receiver is occupied");
        }
        if self.foreign_exit_unproven() {
            return Err("MV original foreign exit is unproven");
        }
        let mut state = self.body.lock().unwrap_or_else(|p| p.into_inner());
        let body = state.as_mut().ok_or("MV original body is borrowed")?;
        if !matches!(body.result, Some(Err(_))) {
            return Ok(false);
        }
        let Some(Err(error)) = body.result.take() else {
            unreachable!()
        };
        *target = Some(error);
        Ok(true)
    }
    pub(crate) fn take_output_in(
        &self,
        target: &mut Option<Result<MvWriteActivationOutput, MvApplicationError>>,
    ) -> Result<(), &'static str> {
        if target.is_some() {
            return Err("MV activation result receiver is occupied");
        }
        if self.foreign_exit_unproven() {
            return Err("original MV activation CPU exit is unproven");
        }
        let mut state = self.body.lock().unwrap_or_else(|p| p.into_inner());
        let body = state
            .as_mut()
            .ok_or("original MV activation body is borrowed")?;
        if body.result.is_none() {
            return Err("original MV activation CPU result is not ready");
        }
        *target = body.result.take();
        Ok(())
    }
}

#[cfg(test)]
mod original_failure_tests {
    use super::*;
    use novarocks_connector_types::ConnectorCodecError;
    use novarocks_failure_types::{FailureClass, FailureProjection, SharedFailureCause};

    #[test]
    fn actual_session_encoding_refusal_keeps_its_connector_fact_and_one_received_cause() {
        let (fixture, original) = novarocks_table_write::write_session::tests::refusing_writer();
        let error = finalized_write_targets(&fixture.session)
            .err()
            .expect("the session encoder refuses the payload");
        let cause = error
            .original_failure()
            .expect("actual Connector refusal is retained")
            .clone();
        let codec = cause
            .downcast_ref::<ConnectorCodecError>()
            .expect("the session preserves the original codec error");
        assert_eq!(codec, &original);
        assert_eq!(cause.failure_fact(), original.failure_fact());
        assert_eq!(cause.failure_fact().class(), FailureClass::Resource);
        assert_eq!(
            error.kind(),
            crate::domain::application::MvApplicationErrorKind::Engine
        );
        assert_eq!(error.compile_control_error(), None);
        let received = error.clone();
        assert_eq!(received.original_failure(), Some(&cause));
        assert_eq!(
            std::error::Error::source(&received)
                .and_then(|source| source.downcast_ref::<SharedFailureCause>()),
            Some(&cause)
        );
        assert_eq!(
            received.original_failure().unwrap().failure_fact(),
            codec.failure_fact()
        );
        let recorded = fixture.recorded.lock().unwrap();
        assert_eq!(recorded.begin, 1);
        assert_eq!(recorded.finish, 0);
        assert_eq!(recorded.abort, 0);
        drop(recorded);
        fixture
            .session
            .abort_for_test(novarocks_table_write::write_session::tests::request_context())
            .expect("retire the same original uncommitted session");
        assert_eq!(fixture.recorded.lock().unwrap().abort, 1);
    }
}
