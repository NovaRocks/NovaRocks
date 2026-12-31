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

//! Result-free SQL physicalization for MV first refresh.
//!
//! A first refresh writes a fresh, empty staging target. This module makes the
//! physical rows needed by that append cohort explicit, so the caller can put a
//! connector writer at the distributed root without materializing data
//! in the coordinator.

mod partition_sources;
pub(crate) mod private_aggregate;
mod sql_shape;
use crate::analyzer::QueryAnalysisPurpose;
use crate::binding::SqlTableBindingId;
use crate::column_id::ColumnRefFactory;
use crate::compiler::RootDistributionRequirement;
use crate::mv_refresh::VisibleAggregateOutput;
use crate::mv_refresh::aggregate_shape::StateCombinator;
use crate::mv_refresh::aggregate_shape::{
    SQL_MV_AGG_RETRACTION_COUNT_STATE_COLUMN, SQL_MV_ROW_ID_COLUMN, SqlAggregateCalls,
    avg_count_state_column_name, avg_sum_state_column_name, rewrite_select_sql_for_state,
    state_column_name,
};
use crate::planner::logical::LogicalPlanNode;
use crate::planner::vocabulary::BRANCH_ID_COLUMN_NAME;
use arrow::datatypes::{DataType, Schema, SchemaRef};
use novarocks_sql_parser::Span;
use novarocks_sql_parser::{ast, build};
use std::collections::BTreeSet;
use std::sync::Arc;

pub use self::partition_sources::{SqlMvPartitionSourceBinding, bind_mv_partition_sources};
pub use self::private_aggregate::branch_union::{
    SqlMvPrivateAggregateBranchWindow, private_aggregate_union_incremental_available,
};
pub use self::private_aggregate::fan_in::private_aggregate_fan_in_incremental_available;
pub use self::private_aggregate::join_delta_source::{
    SqlMvPrivateAggregateSourceWindow, private_aggregate_distinct_join_repair_operand,
    private_aggregate_join_incremental_available,
};
pub use self::private_aggregate::{
    SqlMvPrivateAggregatePlanAvailability, prepare_private_aggregate_result_projection,
    prepare_private_aggregate_result_window, prepare_private_aggregate_state_build,
    private_aggregate_append_only_extrema_available,
    private_aggregate_append_only_sketch_available, private_aggregate_distinct_repair_available,
    private_aggregate_distinct_repair_operand_column, private_aggregate_plan_availability,
    private_aggregate_scoped_bigint_average_operand_column,
    private_aggregate_scoped_extrema_available, private_aggregate_scoped_sketch_available,
};
pub use self::sql_shape::{SqlMvSnapshotPin, SqlMvSnapshotPinOccurrence};
use self::sql_shape::{
    branch_union_queries, pin_state_sql, prepare_projection_full_read_sql,
    prepare_union_projection_full_read_sql,
};

/// SQL-only input for one first-refresh planning step.
///
/// The application has already frozen the target binding before constructing
/// this value.  It deliberately carries neither a connector table handle nor
/// a write operation/cohort: those are lifecycle facts and are attached only
/// after the application admits an exact write lease.
#[allow(
    dead_code,
    reason = "The first-refresh input contract is retained while application-side admission wiring is staged."
)]
pub(crate) struct SqlMvFirstRefreshPlannerInput {
    pub(crate) shape: MvFirstRefreshShape,
    pub(crate) target_contract: MvFirstRefreshTargetContract,
    pub(crate) target_binding: SqlTableBindingId,
    pub(crate) root_distribution: RootDistributionRequirement,
    pub(crate) artifact: SqlMvFirstRefreshArtifactInput,
}

/// A first-refresh artifact before it becomes an immutable plan.  The logical
/// variant contains only SQL planner values; it intentionally has no refresh
/// context or connector authority.
#[expect(
    clippy::large_enum_variant,
    reason = "The inline SQL plan payload avoids an allocation at the compiler handoff boundary."
)]
#[allow(
    dead_code,
    reason = "The first-refresh artifact input preserves the staged SQL-to-application handoff contract."
)]
pub(crate) enum SqlMvFirstRefreshArtifactInput {
    Sql(MvFirstRefreshPhysicalQuery),
    Logical {
        plan: LogicalPlanNode,
        factory: ColumnRefFactory,
        root_hash_column: String,
    },
}

/// Immutable SQL first-refresh artifact handed to the application lifecycle.
///
/// This is the complete SQL boundary: a logical/physical plan, shape, target
/// contract, root distribution requirement and query-local binding token.  In
/// particular, it contains no operation/cohort ID, connector handle/request
/// context, prepared write, catalog object or commit lifecycle value.
#[allow(
    dead_code,
    reason = "The immutable first-refresh plan is retained for the pending application handoff."
)]
pub(crate) struct SqlMvFirstRefreshPlan {
    shape: MvFirstRefreshShape,
    target_contract: MvFirstRefreshTargetContract,
    target_binding: SqlTableBindingId,
    root_distribution: RootDistributionRequirement,
    artifact: SqlMvFirstRefreshPlanArtifact,
}

#[expect(
    clippy::large_enum_variant,
    reason = "The inline SQL plan payload avoids an allocation at the compiler handoff boundary."
)]
#[allow(
    dead_code,
    reason = "The first-refresh artifact remains part of the retained immutable handoff contract."
)]
pub(crate) enum SqlMvFirstRefreshPlanArtifact {
    Sql(MvFirstRefreshPhysicalQuery),
    Logical {
        plan: LogicalPlanNode,
        factory: ColumnRefFactory,
    },
}

/// Canonical, side-effect-free SQL planner for an MV first refresh.
#[allow(
    dead_code,
    reason = "The side-effect-free planner is retained until application-side first-refresh admission is wired."
)]
pub(crate) struct SqlMvFirstRefreshPlanner;

impl SqlMvFirstRefreshPlanner {
    #[allow(
        dead_code,
        reason = "The planner entry point is retained with its staged first-refresh handoff contract."
    )]
    pub(crate) fn plan(
        input: SqlMvFirstRefreshPlannerInput,
    ) -> Result<SqlMvFirstRefreshPlan, String> {
        let (artifact, root_hash_column) = match input.artifact {
            SqlMvFirstRefreshArtifactInput::Sql(sql) => {
                let root_hash_column = sql.root_hash_column().to_string();
                (SqlMvFirstRefreshPlanArtifact::Sql(sql), root_hash_column)
            }
            SqlMvFirstRefreshArtifactInput::Logical {
                plan,
                factory,
                root_hash_column,
            } => {
                if root_hash_column.is_empty() {
                    return Err(
                        "MV first-refresh logical artifact has no root hash column".to_string()
                    );
                }
                (
                    SqlMvFirstRefreshPlanArtifact::Logical { plan, factory },
                    root_hash_column,
                )
            }
        };
        validate_root_distribution(
            &input.root_distribution,
            &root_hash_column,
            input.target_contract.hidden_hash_key(),
        )?;
        Ok(SqlMvFirstRefreshPlan {
            shape: input.shape,
            target_contract: input.target_contract,
            target_binding: input.target_binding,
            root_distribution: input.root_distribution,
            artifact,
        })
    }
}

impl SqlMvFirstRefreshPlan {
    #[allow(
        dead_code,
        reason = "The retained handoff plan exposes its validated SQL shape."
    )]
    pub(crate) const fn shape(&self) -> MvFirstRefreshShape {
        self.shape
    }

    #[allow(
        dead_code,
        reason = "The retained handoff plan exposes its frozen target contract."
    )]
    pub(crate) fn target_contract(&self) -> &MvFirstRefreshTargetContract {
        &self.target_contract
    }

    #[allow(
        dead_code,
        reason = "The retained handoff plan exposes its frozen target binding."
    )]
    pub(crate) const fn target_binding(&self) -> SqlTableBindingId {
        self.target_binding
    }

    #[allow(
        dead_code,
        reason = "The retained handoff plan exposes its root distribution requirement."
    )]
    pub(crate) fn root_distribution(&self) -> &RootDistributionRequirement {
        &self.root_distribution
    }

    #[allow(
        dead_code,
        reason = "The retained handoff plan exposes its frozen SQL artifact."
    )]
    pub(crate) fn into_artifact(self) -> SqlMvFirstRefreshPlanArtifact {
        self.artifact
    }
}

fn validate_root_distribution(
    requirement: &RootDistributionRequirement,
    root_hash_column: &str,
    target_hidden_hash_key: &str,
) -> Result<(), String> {
    if root_hash_column != target_hidden_hash_key {
        return Err(
            "MV first-refresh root distribution does not match the target hidden hash key"
                .to_string(),
        );
    }
    match requirement {
        RootDistributionRequirement::ShuffleOutputName(name)
            if !name.is_empty() && name == root_hash_column =>
        {
            Ok(())
        }
        RootDistributionRequirement::ShuffleOutputName(_) => Err(
            "MV first-refresh root distribution output name does not match the SQL artifact"
                .to_string(),
        ),
        RootDistributionRequirement::ShuffleOutputOrdinal(_) => {
            Err("MV first-refresh requires a named root distribution key".to_string())
        }
        RootDistributionRequirement::Any if root_hash_column.is_empty() => Ok(()),
        RootDistributionRequirement::Any => {
            Err("aggregate MV first-refresh requires its named distribution key".to_string())
        }
    }
}

fn first_refresh_distribution(root_hash_column: &str) -> RootDistributionRequirement {
    if root_hash_column.is_empty() {
        RootDistributionRequirement::Any
    } else {
        RootDistributionRequirement::ShuffleOutputName(root_hash_column.to_string())
    }
}

/// Immutable SQL artifact for a distributed first-refresh write.
///
/// `root_hash_column` is the target contract's hidden apply key. The
/// planner must derive its actual writer fanout from the admitted topology.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct MvFirstRefreshPhysicalQuery {
    query: Box<ast::Query>,
    root_hash_column: String,
}

/// Move-only query artifact for a first-refresh write.
///
/// Applications can retain and hand this value back to SQL, but cannot read
/// its syntax tree or obtain a logical/physical planner graph from it.
pub struct SqlMvFirstRefreshArtifact {
    original_definition: bool,
    physical: MvFirstRefreshPhysicalQuery,
    captured_sources: bool,
    has_exact_aggregate_fan_in: bool,
    partition_sources: Option<Vec<SqlMvPartitionSourceBinding>>,
    private_aggregate: Option<private_aggregate::PrivateAggregateComputation>,
}

impl SqlMvFirstRefreshArtifact {
    /// Use the already analyzed, authorized relation bindings of the original query.
    pub fn from_definition(query: ast::Query) -> Self {
        let mut artifact = Self::from_physical(MvFirstRefreshPhysicalQuery {
            query: Box::new(query),
            root_hash_column: String::new(),
        });
        artifact.original_definition = true;
        artifact.captured_sources = true;
        artifact
    }

    pub fn is_original_definition(&self) -> bool {
        self.original_definition
    }

    fn from_physical(physical: MvFirstRefreshPhysicalQuery) -> Self {
        Self {
            physical,
            original_definition: false,
            captured_sources: false,
            has_exact_aggregate_fan_in: false,
            partition_sources: None,
            private_aggregate: None,
        }
    }

    pub fn with_partition_sources(mut self, bindings: Vec<SqlMvPartitionSourceBinding>) -> Self {
        self.partition_sources = Some(bindings);
        self
    }

    pub fn root_hash_column(&self) -> &str {
        self.physical.root_hash_column()
    }

    pub fn uses_captured_sources(&self) -> bool {
        self.captured_sources
    }

    fn query(&self) -> &ast::Query {
        &self.physical.query
    }

    /// Declare the catalog observations for the artifact's quoted relations
    /// without giving the application custody of the query AST.
    pub fn quoted_metadata_catalogs(
        &self,
        current_catalog: Option<&str>,
        current_database: &str,
        control: &crate::compiler::SqlCompileControl,
    ) -> Result<Vec<novarocks_connector_types::CatalogName>, crate::compiler::SqlCompileError> {
        crate::compiler::quoted_metadata_catalogs(
            self.query(),
            current_catalog,
            current_database,
            control,
        )
    }

    /// Declare exact SchemaOnly requests for this original opaque query.
    pub fn catalog_preparation(
        &self,
        current_catalog: Option<&str>,
        current_database: &str,
        control: crate::compiler::SqlCompileControl,
        qualifications: crate::compiler::CatalogQualifications,
    ) -> Result<crate::compiler::SqlCapturedCatalogPreparation, crate::compiler::SqlCompileError>
    {
        control.check()?;
        crate::compiler::SqlCapturedCatalogPreparation::try_new_with_qualifications(
            self.query().clone(),
            current_catalog,
            current_database,
            control,
            qualifications,
        )
    }
}

/// Immutable application facts required to consume one opaque first-refresh
/// source.  Connector handles, write leases, lifecycle state and wire payloads
/// are deliberately absent.
pub struct SqlMvFirstRefreshAnalyzeContext<'a> {
    pub sql_semantics: crate::sql_mode::SqlSemanticSettings,
    pub current_catalog: Option<String>,
    pub current_database: String,
    pub optimizer_settings: crate::compiler::SessionOptimizerSettings,
    pub environment: crate::compiler::SqlPlanningEnvironment,
    pub catalog: &'a dyn crate::compiler::SqlCatalogSnapshot,
    pub functions: &'a dyn crate::compiler::SqlFunctionCatalog,

    pub sealed_functions: std::sync::Arc<novarocks_functions::PureEngineFunctionCatalog>,
    pub constant_policy: novarocks_functions::ConstantValidation,
    pub control: crate::compiler::SqlCompileControl,
    pub sink: crate::planning::dml::DmlWritePlanInput,
}

pub struct SqlMvFirstRefreshAnalyzed {
    analyzed: crate::compiler::SqlAnalyzedQuery,
    sink: crate::planning::dml::DmlWritePlanInput,
    settings: crate::compiler::SessionOptimizerSettings,
}

/// Exact planning request for the signed visible projection of a T window.
pub struct SqlMvPrivateAggregateWindowAnalyzeContext<'a> {
    pub current_catalog: Option<String>,
    pub current_database: String,
    pub optimizer_settings: crate::compiler::SessionOptimizerSettings,
    pub environment: crate::compiler::SqlPlanningEnvironment,
    pub catalog: &'a dyn crate::compiler::SqlCatalogSnapshot,
    pub functions: &'a dyn crate::compiler::SqlFunctionCatalog,
    pub sealed_functions: Arc<novarocks_functions::PureEngineFunctionCatalog>,
    pub constant_policy: novarocks_functions::ConstantValidation,
    pub control: crate::compiler::SqlCompileControl,
}

/// Freeze the state window's visible tuples and the original connector sign.
/// The result can feed either a read-only prefix probe or final content apply.
pub fn analyze_private_aggregate_result_window(
    artifact: SqlMvFirstRefreshArtifact,
    context: SqlMvPrivateAggregateWindowAnalyzeContext<'_>,
) -> Result<crate::compiler::SqlAnalyzedQuery, crate::compiler::SqlCompileError> {
    let SqlMvFirstRefreshArtifact {
        physical,
        private_aggregate,
        ..
    } = artifact;
    let Some(
        private @ private_aggregate::PrivateAggregateComputation::Project {
            window: Some(_), ..
        },
    ) = private_aggregate
    else {
        return Err(crate::compiler::SqlCompileError::InvalidRequest(
            "private state change analysis requires its exact signed artifact".into(),
        ));
    };
    analyze_private_aggregate_producer(physical, private, context)
}

/// Compute the fixed-head replacement events for a signed source window.
pub fn analyze_private_aggregate_state_incremental(
    artifact: SqlMvFirstRefreshArtifact,
    source_table: &novarocks_catalog_types::naming::TableIdentity,
    source_from: i64,
    source_to: i64,
    state_target: &crate::compiler::SqlMvContentApplyTarget,
    routes: Vec<crate::planning::dml::DmlChangeStreamRoute>,
    context: SqlMvPrivateAggregateWindowAnalyzeContext<'_>,
) -> Result<SqlMvIncrementalRefreshAnalyzed, crate::compiler::SqlCompileError> {
    let SqlMvFirstRefreshArtifact {
        physical,
        private_aggregate,
        partition_sources,
        ..
    } = artifact;
    let Some(private_aggregate::PrivateAggregateComputation::Build { layout }) = private_aggregate
    else {
        return Err(crate::compiler::SqlCompileError::InvalidRequest(
            "private incremental state requires the original aggregate artifact".into(),
        ));
    };
    if source_from < 0 || source_to < 0 || source_from == source_to || partition_sources.is_some() {
        return Err(crate::compiler::SqlCompileError::InvalidRequest(
            "private incremental state requires two distinct exact source snapshots".into(),
        ));
    }
    let private = private_aggregate::PrivateAggregateComputation::Incremental {
        layout,
        source: private_aggregate::StateWindow {
            table: source_table.clone(),
            from: source_from,
            to: source_to,
        },
        target: state_target.clone(),
    };
    let control = context.control.clone();
    let analyzed = analyze_private_aggregate_producer(physical, private, context)?;
    analyze_mv_preweighted_content_change_stream(analyzed, state_target, routes, &control)
}

/// Compute fixed-head T events with exact integral extremum witnesses from a
/// connector-qualified insert-only source window.
pub fn analyze_private_aggregate_state_append_only_extrema(
    artifact: SqlMvFirstRefreshArtifact,
    source: &SqlMvPrivateAggregateSourceWindow,
    facts: &novarocks_connector_api::connector::ConnectorChangeWindowFacts,
    state_target: &crate::compiler::SqlMvContentApplyTarget,
    routes: Vec<crate::planning::dml::DmlChangeStreamRoute>,
    context: SqlMvPrivateAggregateWindowAnalyzeContext<'_>,
) -> Result<SqlMvIncrementalRefreshAnalyzed, crate::compiler::SqlCompileError> {
    analyze_private_aggregate_state_append_only(
        artifact,
        source,
        facts,
        state_target,
        routes,
        context,
        AppendOnlyFamily::Extrema,
    )
}

/// Compute fixed-head T events with the original durable Trino sketch from a
/// connector-qualified insert-only source window.
pub fn analyze_private_aggregate_state_append_only_sketch(
    artifact: SqlMvFirstRefreshArtifact,
    source: &SqlMvPrivateAggregateSourceWindow,
    facts: &novarocks_connector_api::connector::ConnectorChangeWindowFacts,
    state_target: &crate::compiler::SqlMvContentApplyTarget,
    routes: Vec<crate::planning::dml::DmlChangeStreamRoute>,
    context: SqlMvPrivateAggregateWindowAnalyzeContext<'_>,
) -> Result<SqlMvIncrementalRefreshAnalyzed, crate::compiler::SqlCompileError> {
    analyze_private_aggregate_state_append_only(
        artifact,
        source,
        facts,
        state_target,
        routes,
        context,
        AppendOnlyFamily::Sketch,
    )
}

#[derive(Clone, Copy)]
enum AppendOnlyFamily {
    Extrema,
    Sketch,
}

impl AppendOnlyFamily {
    fn name(self) -> &'static str {
        match self {
            Self::Extrema => "extrema",
            Self::Sketch => "sketch",
        }
    }
}

fn analyze_private_aggregate_state_append_only(
    artifact: SqlMvFirstRefreshArtifact,
    source: &SqlMvPrivateAggregateSourceWindow,
    facts: &novarocks_connector_api::connector::ConnectorChangeWindowFacts,
    state_target: &crate::compiler::SqlMvContentApplyTarget,
    routes: Vec<crate::planning::dml::DmlChangeStreamRoute>,
    context: SqlMvPrivateAggregateWindowAnalyzeContext<'_>,
    family: AppendOnlyFamily,
) -> Result<SqlMvIncrementalRefreshAnalyzed, crate::compiler::SqlCompileError> {
    use novarocks_connector_api::connector::{
        ConnectorChangeWindowFacts, ConnectorChangeWindowNegativeWeight,
    };
    let SqlMvFirstRefreshArtifact {
        physical,
        private_aggregate,
        partition_sources,
        ..
    } = artifact;
    let Some(private_aggregate::PrivateAggregateComputation::Build { layout }) = private_aggregate
    else {
        return Err(crate::compiler::SqlCompileError::InvalidRequest(format!(
            "append-only {} requires the original aggregate artifact",
            family.name()
        )));
    };
    if source.from_snapshot < 0
        || source.to_snapshot < 0
        || source.from_snapshot == source.to_snapshot
        || !source.has_delta
        || source.equivalent_context_from.is_some()
        || partition_sources.is_some()
        || (matches!(family, AppendOnlyFamily::Sketch)
            && !private_aggregate::supports_append_sketch_layout(&layout))
        || !matches!(
            facts,
            ConnectorChangeWindowFacts::Difference {
                negative_weight: ConnectorChangeWindowNegativeWeight::Absent,
                ..
            }
        )
    {
        return Err(crate::compiler::SqlCompileError::InvalidRequest(format!(
            "append-only {} requires its exact connector window with no negative weights",
            family.name()
        )));
    }
    let window = private_aggregate::StateWindow {
        table: source.table.clone(),
        from: source.from_snapshot,
        to: source.to_snapshot,
    };
    let private = match family {
        AppendOnlyFamily::Extrema => {
            private_aggregate::PrivateAggregateComputation::AppendOnlyExtrema {
                layout,
                source: window,
                occurrence: source.occurrence,
                target: state_target.clone(),
            }
        }
        AppendOnlyFamily::Sketch => {
            private_aggregate::PrivateAggregateComputation::AppendOnlySketch {
                layout,
                source: window,
                occurrence: source.occurrence,
                target: state_target.clone(),
            }
        }
    };
    let control = context.control.clone();
    let analyzed = analyze_private_aggregate_producer(physical, private, context)?;
    analyze_mv_preweighted_content_change_stream(analyzed, state_target, routes, &control)
}

/// Author a checked scoped repair from the original pinned aggregate.
/// The caller supplies the connector-qualified source window and runs the
/// finalized plan with its required scope feedback. A sliced To binding must
/// cover every exact group possibly invalidated by the original signed window.
pub fn analyze_private_aggregate_distinct_repair(
    artifact: SqlMvFirstRefreshArtifact,
    source: &SqlMvPrivateAggregateSourceWindow,
    sliced_to: Option<&SqlMvPartitionSourceBinding>,
    state_target: &crate::compiler::SqlMvContentApplyTarget,
    routes: Vec<crate::planning::dml::DmlChangeStreamRoute>,
    context: SqlMvPrivateAggregateWindowAnalyzeContext<'_>,
) -> Result<SqlMvIncrementalRefreshAnalyzed, crate::compiler::SqlCompileError> {
    let SqlMvFirstRefreshArtifact {
        physical,
        private_aggregate,
        partition_sources,
        ..
    } = artifact;
    let Some(private_aggregate::PrivateAggregateComputation::Build { layout }) = private_aggregate
    else {
        return Err(crate::compiler::SqlCompileError::InvalidRequest(
            "Scoped repair needs the original private aggregate build".into(),
        ));
    };
    if source.from_snapshot < 0
        || source.to_snapshot < 0
        || source.from_snapshot == source.to_snapshot
        || !source.has_delta
        || source.equivalent_context_from.is_some()
        || partition_sources.is_some()
    {
        return Err(crate::compiler::SqlCompileError::InvalidRequest(
            "Scoped repair needs two distinct pinned snapshots of its source".into(),
        ));
    }
    let window = private_aggregate::StateWindow {
        table: source.table.clone(),
        from: source.from_snapshot,
        to: source.to_snapshot,
    };
    let control = context.control.clone();
    let mut analyzed = analyze_original_private_aggregate_input(physical, context)?;
    let claim = analyzed.rewrite_private_distinct_repair(
        &layout,
        &window,
        source.occurrence,
        sliced_to,
        state_target,
        &control,
    )?;
    let mut result =
        analyze_mv_preweighted_content_change_stream(analyzed, state_target, routes, &control)?;
    result.required_repair_scope = Some(claim);
    Ok(result)
}

/// Produce exact scoped repair for one direct COUNT(DISTINCT BIGINT) over the
/// original two-source INNER or CROSS join, using fixed To on both sources.
pub fn analyze_private_aggregate_distinct_join_repair(
    artifact: SqlMvFirstRefreshArtifact,
    windows: &[SqlMvPrivateAggregateSourceWindow],
    state_target: &crate::compiler::SqlMvContentApplyTarget,
    routes: Vec<crate::planning::dml::DmlChangeStreamRoute>,
    context: SqlMvPrivateAggregateWindowAnalyzeContext<'_>,
) -> Result<SqlMvIncrementalRefreshAnalyzed, crate::compiler::SqlCompileError> {
    let SqlMvFirstRefreshArtifact {
        physical,
        private_aggregate,
        partition_sources,
        ..
    } = artifact;
    let Some(private_aggregate::PrivateAggregateComputation::Build { layout }) = private_aggregate
    else {
        return Err(crate::compiler::SqlCompileError::InvalidRequest(
            "Scoped JOIN DISTINCT needs the original private aggregate build".into(),
        ));
    };
    if partition_sources.is_some() {
        return Err(crate::compiler::SqlCompileError::InvalidRequest(
            "Scoped JOIN DISTINCT requires the two original fixed To reads".into(),
        ));
    }
    let control = context.control.clone();
    let mut analyzed = analyze_original_private_aggregate_input(physical, context)?;
    let claim = analyzed.rewrite_private_distinct_repair_source(
        &layout,
        private_aggregate::DistinctRepairSource::Join(windows),
        state_target,
        &control,
    )?;
    let mut result =
        analyze_mv_preweighted_content_change_stream(analyzed, state_target, routes, &control)?;
    result.required_repair_scope = Some(claim);
    Ok(result)
}

/// Compute signed AVG events using the original aggregation on exactly R.
/// The original signed source and any separately proven To slice must cover
/// the same frozen occurrence and snapshots. No value is widened or rounded
/// differently from the ordinary BIGINT AVG.
pub fn analyze_private_aggregate_scoped_bigint_average(
    artifact: SqlMvFirstRefreshArtifact,
    source: &SqlMvPrivateAggregateSourceWindow,
    sliced_to: Option<&SqlMvPartitionSourceBinding>,
    state_target: &crate::compiler::SqlMvContentApplyTarget,
    routes: Vec<crate::planning::dml::DmlChangeStreamRoute>,
    context: SqlMvPrivateAggregateWindowAnalyzeContext<'_>,
) -> Result<SqlMvIncrementalRefreshAnalyzed, crate::compiler::SqlCompileError> {
    let SqlMvFirstRefreshArtifact {
        physical,
        private_aggregate,
        partition_sources,
        ..
    } = artifact;
    let Some(private_aggregate::PrivateAggregateComputation::Build { layout }) = private_aggregate
    else {
        return Err(crate::compiler::SqlCompileError::InvalidRequest(
            "Scoped BIGINT AVG needs the original private aggregate build".into(),
        ));
    };
    if source.from_snapshot < 0
        || source.to_snapshot < 0
        || source.from_snapshot == source.to_snapshot
        || !source.has_delta
        || source.equivalent_context_from.is_some()
        || partition_sources.is_some()
    {
        return Err(crate::compiler::SqlCompileError::InvalidRequest(
            "Scoped BIGINT AVG needs two distinct pinned snapshots of its source".into(),
        ));
    }
    let window = private_aggregate::StateWindow {
        table: source.table.clone(),
        from: source.from_snapshot,
        to: source.to_snapshot,
    };
    let control = context.control.clone();
    let mut analyzed = analyze_original_private_aggregate_input(physical, context)?;
    let claim = analyzed.rewrite_private_scoped_bigint_average(
        &layout,
        &window,
        source.occurrence,
        sliced_to,
        state_target,
        &control,
    )?;
    let mut result =
        analyze_mv_preweighted_content_change_stream(analyzed, state_target, routes, &control)?;
    result.required_repair_scope = Some(claim);
    Ok(result)
}

/// Compute exact signed extremum events, repairing only exhausted witnesses.
/// The caller supplies the Connector's original qualified Difference and
/// any compatible To slice, and runs the required feedback during execution.
pub fn analyze_private_aggregate_scoped_extrema(
    artifact: SqlMvFirstRefreshArtifact,
    source: &SqlMvPrivateAggregateSourceWindow,
    facts: &novarocks_connector_api::connector::ConnectorChangeWindowFacts,
    sliced_to: Option<&SqlMvPartitionSourceBinding>,
    state_target: &crate::compiler::SqlMvContentApplyTarget,
    routes: Vec<crate::planning::dml::DmlChangeStreamRoute>,
    context: SqlMvPrivateAggregateWindowAnalyzeContext<'_>,
) -> Result<SqlMvIncrementalRefreshAnalyzed, crate::compiler::SqlCompileError> {
    use novarocks_connector_api::connector::{
        ConnectorChangeWindowFacts, ConnectorChangeWindowNegativeWeight,
    };
    let SqlMvFirstRefreshArtifact {
        physical,
        private_aggregate,
        partition_sources,
        ..
    } = artifact;
    let Some(private_aggregate::PrivateAggregateComputation::Build { layout }) = private_aggregate
    else {
        return Err(crate::compiler::SqlCompileError::InvalidRequest(
            "Scoped extrema needs its original aggregate build".into(),
        ));
    };
    if source.from_snapshot < 0
        || source.to_snapshot < 0
        || source.from_snapshot == source.to_snapshot
        || !source.has_delta
        || source.equivalent_context_from.is_some()
        || partition_sources.is_some()
        || !matches!(
            facts,
            ConnectorChangeWindowFacts::Difference {
                negative_weight: ConnectorChangeWindowNegativeWeight::Possible,
                ..
            }
        )
    {
        return Err(crate::compiler::SqlCompileError::InvalidRequest(
            "Scoped extrema needs its original pinned signed Difference".into(),
        ));
    }
    let window = private_aggregate::StateWindow {
        table: source.table.clone(),
        from: source.from_snapshot,
        to: source.to_snapshot,
    };
    let control = context.control.clone();
    let mut analyzed = analyze_original_private_aggregate_input(physical, context)?;
    let claim = analyzed.rewrite_private_scoped_extrema(
        &layout,
        &window,
        source.occurrence,
        sliced_to,
        state_target,
        &control,
    )?;
    let mut result =
        analyze_mv_preweighted_content_change_stream(analyzed, state_target, routes, &control)?;
    result.required_repair_scope = Some(claim);
    Ok(result)
}

/// Compute exact signed HLL events, repairing groups with a net non-NULL
/// retraction using the original complete sketch producer on the fixed To.
pub fn analyze_private_aggregate_scoped_sketch(
    artifact: SqlMvFirstRefreshArtifact,
    source: &SqlMvPrivateAggregateSourceWindow,
    facts: &novarocks_connector_api::connector::ConnectorChangeWindowFacts,
    sliced_to: Option<&SqlMvPartitionSourceBinding>,
    state_target: &crate::compiler::SqlMvContentApplyTarget,
    routes: Vec<crate::planning::dml::DmlChangeStreamRoute>,
    context: SqlMvPrivateAggregateWindowAnalyzeContext<'_>,
) -> Result<SqlMvIncrementalRefreshAnalyzed, crate::compiler::SqlCompileError> {
    use novarocks_connector_api::connector::{
        ConnectorChangeWindowFacts, ConnectorChangeWindowNegativeWeight,
    };
    let SqlMvFirstRefreshArtifact {
        physical,
        private_aggregate,
        partition_sources,
        ..
    } = artifact;
    let Some(private_aggregate::PrivateAggregateComputation::Build { layout }) = private_aggregate
    else {
        return Err(crate::compiler::SqlCompileError::InvalidRequest(
            "Scoped sketch needs its original aggregate build".into(),
        ));
    };
    if source.from_snapshot < 0
        || source.to_snapshot < 0
        || source.from_snapshot == source.to_snapshot
        || !source.has_delta
        || source.equivalent_context_from.is_some()
        || partition_sources.is_some()
        || !private_aggregate::supports_append_sketch_layout(&layout)
        || !matches!(
            facts,
            ConnectorChangeWindowFacts::Difference {
                negative_weight: ConnectorChangeWindowNegativeWeight::Possible,
                ..
            }
        )
    {
        return Err(crate::compiler::SqlCompileError::InvalidRequest(
            "Scoped sketch needs its original pinned signed Difference".into(),
        ));
    }
    let window = private_aggregate::StateWindow {
        table: source.table.clone(),
        from: source.from_snapshot,
        to: source.to_snapshot,
    };
    let control = context.control.clone();
    let mut analyzed = analyze_private_aggregate_input(
        physical,
        context,
        private_aggregate::analysis_purpose_for_layout(&layout),
    )?;
    let claim = analyzed.rewrite_private_scoped_sketch(
        &layout,
        &window,
        source.occurrence,
        sliced_to,
        state_target,
        &control,
    )?;
    let mut result =
        analyze_mv_preweighted_content_change_stream(analyzed, state_target, routes, &control)?;
    result.required_repair_scope = Some(claim);
    Ok(result)
}

/// Compute fixed-head replacement events from the original two-occurrence
/// inner or cross join and the exact signed source windows in definition order.
pub fn analyze_private_aggregate_state_join_incremental(
    artifact: SqlMvFirstRefreshArtifact,
    windows: &[SqlMvPrivateAggregateSourceWindow],
    state_target: &crate::compiler::SqlMvContentApplyTarget,
    routes: Vec<crate::planning::dml::DmlChangeStreamRoute>,
    context: SqlMvPrivateAggregateWindowAnalyzeContext<'_>,
) -> Result<SqlMvIncrementalRefreshAnalyzed, crate::compiler::SqlCompileError> {
    let SqlMvFirstRefreshArtifact {
        physical,
        private_aggregate,
        partition_sources,
        ..
    } = artifact;
    let Some(private_aggregate::PrivateAggregateComputation::Build { layout }) = private_aggregate
    else {
        return Err(crate::compiler::SqlCompileError::InvalidRequest(
            "private JOIN state requires its original aggregate artifact".into(),
        ));
    };
    if partition_sources.is_some() {
        return Err(crate::compiler::SqlCompileError::InvalidRequest(
            "private JOIN state windows differ from its original slice selection".into(),
        ));
    }
    let private = private_aggregate::PrivateAggregateComputation::JoinIncremental {
        layout,
        windows: windows.to_vec(),
        target: state_target.clone(),
    };
    let control = context.control.clone();
    let analyzed = analyze_private_aggregate_producer(physical, private, context)?;
    analyze_mv_preweighted_content_change_stream(analyzed, state_target, routes, &control)
}

/// Compute one fixed-parent signed T bag from its ordered original UNION ALL arms.
pub fn analyze_private_aggregate_state_union_incremental(
    artifact: SqlMvFirstRefreshArtifact,
    windows: Vec<SqlMvPrivateAggregateBranchWindow>,
    state_target: &crate::compiler::SqlMvContentApplyTarget,
    routes: Vec<crate::planning::dml::DmlChangeStreamRoute>,
    context: SqlMvPrivateAggregateWindowAnalyzeContext<'_>,
) -> Result<SqlMvIncrementalRefreshAnalyzed, crate::compiler::SqlCompileError> {
    let SqlMvFirstRefreshArtifact {
        physical,
        private_aggregate,
        partition_sources,
        ..
    } = artifact;
    let Some(private_aggregate::PrivateAggregateComputation::BuildUnion { layout, branches }) =
        private_aggregate
    else {
        return Err(crate::compiler::SqlCompileError::InvalidRequest(
            "private signed UNION requires its original aggregate artifact".into(),
        ));
    };
    if partition_sources.is_some() || windows.len() != branches {
        return Err(crate::compiler::SqlCompileError::InvalidRequest(
            "private signed UNION differs from its original ordered branches".into(),
        ));
    }
    let private = private_aggregate::PrivateAggregateComputation::UnionIncremental {
        layout,
        windows,
        target: state_target.clone(),
    };
    let control = context.control.clone();
    let analyzed = analyze_private_aggregate_producer(physical, private, context)?;
    analyze_mv_preweighted_content_change_stream(analyzed, state_target, routes, &control)
}

/// Compute replacements for one original aggregate fed by the ordered
/// difference windows of its direct UNION ALL inputs.
pub fn analyze_private_aggregate_state_fan_in_incremental(
    artifact: SqlMvFirstRefreshArtifact,
    windows: &[SqlMvPrivateAggregateSourceWindow],
    state_target: &crate::compiler::SqlMvContentApplyTarget,
    routes: Vec<crate::planning::dml::DmlChangeStreamRoute>,
    context: SqlMvPrivateAggregateWindowAnalyzeContext<'_>,
) -> Result<SqlMvIncrementalRefreshAnalyzed, crate::compiler::SqlCompileError> {
    let SqlMvFirstRefreshArtifact {
        physical,
        private_aggregate,
        partition_sources,
        has_exact_aggregate_fan_in,
        ..
    } = artifact;
    let Some(private_aggregate::PrivateAggregateComputation::Build { layout }) = private_aggregate
    else {
        return Err(crate::compiler::SqlCompileError::InvalidRequest(
            "private fan-in state requires its original aggregate artifact".into(),
        ));
    };
    if !has_exact_aggregate_fan_in || partition_sources.is_some() {
        return Err(crate::compiler::SqlCompileError::InvalidRequest(
            "private fan-in state windows differ from its exact original UNION ALL".into(),
        ));
    }
    let private = private_aggregate::PrivateAggregateComputation::FanInIncremental {
        layout,
        windows: windows.to_vec(),
        target: state_target.clone(),
    };
    let control = context.control.clone();
    let analyzed = analyze_private_aggregate_producer(physical, private, context)?;
    analyze_mv_preweighted_content_change_stream(analyzed, state_target, routes, &control)
}

/// Original SQL and connector facts for one identity-partition rebuild.
pub struct SqlMvPrivateAggregatePartitionReplaceInput<'a> {
    pub source_slices: &'a [SqlMvPartitionSourceBinding],
    pub state_target: &'a crate::compiler::SqlMvContentApplyTarget,
    pub group_key_ordinals: &'a [usize],
    pub affected: &'a novarocks_connector_types::ConnectorExactSourcePartitionSlice,
    pub routes: Vec<crate::planning::dml::DmlChangeStreamRoute>,
}

pub fn analyze_private_aggregate_partition_replace(
    artifact: SqlMvFirstRefreshArtifact,
    input: SqlMvPrivateAggregatePartitionReplaceInput<'_>,
    context: SqlMvPrivateAggregateWindowAnalyzeContext<'_>,
) -> Result<SqlMvIncrementalRefreshAnalyzed, crate::compiler::SqlCompileError> {
    let SqlMvFirstRefreshArtifact {
        physical,
        private_aggregate,
        partition_sources,
        ..
    } = artifact;
    let Some(private_aggregate::PrivateAggregateComputation::Build { layout }) = private_aggregate
    else {
        return Err(crate::compiler::SqlCompileError::InvalidRequest(
            "private partition replacement requires the original aggregate artifact".into(),
        ));
    };
    if partition_sources.is_some() {
        return Err(crate::compiler::SqlCompileError::InvalidRequest(
            "private partition replacement has multiple To slice declarations".into(),
        ));
    }
    let scope = private_aggregate::partition_replace::PartitionReplacement {
        sources: input.source_slices.to_vec(),
        target: input.state_target.clone(),
        group_key_ordinals: input.group_key_ordinals.to_vec(),
        affected: input.affected.clone(),
    };
    let control = context.control.clone();
    let private =
        private_aggregate::PrivateAggregateComputation::PartitionReplace { layout, scope };
    let analyzed = analyze_private_aggregate_producer(physical, private, context)?;
    analyze_mv_preweighted_content_change_stream(
        analyzed,
        input.state_target,
        input.routes,
        &control,
    )
}

fn analyze_private_aggregate_producer(
    physical: MvFirstRefreshPhysicalQuery,
    private: private_aggregate::PrivateAggregateComputation,
    context: SqlMvPrivateAggregateWindowAnalyzeContext<'_>,
) -> Result<crate::compiler::SqlAnalyzedQuery, crate::compiler::SqlCompileError> {
    let control = context.control.clone();
    let mut analyzed =
        analyze_private_aggregate_input(physical, context, private.analysis_purpose())?;
    analyzed.rewrite_private_aggregate_state(private, &control)?;
    Ok(analyzed)
}

fn analyze_original_private_aggregate_input(
    physical: MvFirstRefreshPhysicalQuery,
    context: SqlMvPrivateAggregateWindowAnalyzeContext<'_>,
) -> Result<crate::compiler::SqlAnalyzedQuery, crate::compiler::SqlCompileError> {
    analyze_private_aggregate_input(physical, context, QueryAnalysisPurpose::Ordinary)
}

fn analyze_private_aggregate_input(
    physical: MvFirstRefreshPhysicalQuery,
    context: SqlMvPrivateAggregateWindowAnalyzeContext<'_>,
    purpose: QueryAnalysisPurpose,
) -> Result<crate::compiler::SqlAnalyzedQuery, crate::compiler::SqlCompileError> {
    let request = crate::compiler::SqlAnalyzeRequest::new(
        crate::compiler::SqlStatementInput::parsed_query(physical.query),
        crate::compiler::SqlCompileIntent::Query,
        crate::compiler::SqlSessionContext {
            sql_semantics: crate::sql_mode::SqlSemanticSettings::default(),
            current_catalog: context.current_catalog,
            current_database: context.current_database,
            optimizer_settings: context.optimizer_settings,
        },
        context.environment,
        context.catalog,
        context.functions,
        context.sealed_functions,
        None,
        context.constant_policy,
        context.control,
    )
    .with_analysis_purpose(purpose);
    crate::compiler::SqlCompiler::analyze(request)?.into_pending()
}

/// Compile an opaque first-refresh source directly into a sealed connector
/// write plan.  No raw SQL, logical plan, optimizer tree, or physical graph
/// can cross this terminal boundary.
pub fn analyze_mv_first_refresh_connector_write(
    artifact: SqlMvFirstRefreshArtifact,
    context: SqlMvFirstRefreshAnalyzeContext<'_>,
    evaluate: impl FnOnce(
        Box<[crate::compiler::RelationArgumentNeed]>,
    ) -> Result<
        Box<[crate::compiler::RelationArgumentFact]>,
        crate::compiler::SqlCompileError,
    >,
) -> Result<SqlMvFirstRefreshAnalyzed, crate::compiler::SqlCompileError> {
    if matches!(
        &artifact.private_aggregate,
        Some(private_aggregate::PrivateAggregateComputation::Project {
            window: Some(_),
            ..
        }) | Some(private_aggregate::PrivateAggregateComputation::Incremental { .. })
            | Some(private_aggregate::PrivateAggregateComputation::AppendOnlySketch { .. })
            | Some(private_aggregate::PrivateAggregateComputation::JoinIncremental { .. })
            | Some(private_aggregate::PrivateAggregateComputation::UnionIncremental { .. })
            | Some(private_aggregate::PrivateAggregateComputation::FanInIncremental { .. })
            | Some(private_aggregate::PrivateAggregateComputation::PartitionReplace { .. })
    ) {
        return Err(crate::compiler::SqlCompileError::InvalidRequest(
            "a signed private aggregate plan requires the change-stream terminal".into(),
        ));
    }
    let root_distribution = if matches!(
        &artifact.private_aggregate,
        Some(private_aggregate::PrivateAggregateComputation::Project { .. })
    ) {
        RootDistributionRequirement::Any
    } else {
        first_refresh_distribution(artifact.root_hash_column())
    };
    let settings = context.optimizer_settings.clone();
    let control = context.control.clone();
    let purpose = artifact.private_aggregate.as_ref().map_or(
        QueryAnalysisPurpose::Ordinary,
        private_aggregate::PrivateAggregateComputation::analysis_purpose,
    );
    let request = || {
        crate::compiler::SqlAnalyzeRequest::new(
            crate::compiler::SqlStatementInput::parsed_query(artifact.physical.query.clone()),
            crate::compiler::SqlCompileIntent::IcebergWrite {
                root_distribution: root_distribution.clone(),
            },
            crate::compiler::SqlSessionContext {
                sql_semantics: context.sql_semantics.clone(),
                current_catalog: context.current_catalog.clone(),
                current_database: context.current_database.clone(),
                optimizer_settings: context.optimizer_settings.clone(),
            },
            context.environment,
            context.catalog,
            context.functions,
            Arc::clone(&context.sealed_functions),
            None,
            context.constant_policy,
            context.control.clone(),
        )
        .with_analysis_purpose(purpose)
    };
    let mut analyzed =
        crate::compiler::SqlCompiler::analyze_with_table_arguments(request, evaluate)?
            .into_pending()?;
    if let Some(sources) = artifact.partition_sources {
        bind_mv_partition_sources(&mut analyzed, &sources, &control)?;
    }
    if let Some(private) = artifact.private_aggregate {
        analyzed.rewrite_private_aggregate_state(private, &control)?;
    }
    Ok(SqlMvFirstRefreshAnalyzed {
        analyzed,
        sink: if artifact.original_definition {
            context.sink
        } else {
            context.sink.require_input_drain()
        },
        settings,
    })
}

pub fn compile_final_mv_first_refresh_connector_write_plan(
    analyzed: SqlMvFirstRefreshAnalyzed,
    statistics: &crate::planning::dml::DmlStatisticsSnapshot,
    workers: crate::compiler::OptimizerWorkerCount,
    control: crate::compiler::SqlCompileControl,
    required_aggregations: &[novarocks_connector_api::connector::StatisticsRequiredAggregation],
    write_target_ordinal: novarocks_connector_types::WriteTargetOrdinal,
    final_write: crate::planning::dml::DmlFinalWritePlanContext,
) -> Result<crate::compiler::SqlAuthoredPhysicalPlan, crate::compiler::SqlCompileError> {
    let decimal_overflow_policy = analyzed.analyzed.decimal_overflow_policy();
    crate::planning::dml::compile_final_connector_write_plan(
        crate::compiler::SqlOptimizeRequest::new(analyzed.analyzed, statistics, workers, control),
        analyzed.sink,
        write_target_ordinal,
        required_aggregations,
        &analyzed.settings,
        final_write,
        decimal_overflow_policy,
    )
}

pub fn begin_final_mv_first_refresh_connector_write_plan(
    analyzed: SqlMvFirstRefreshAnalyzed,
    statistics: &crate::planning::dml::DmlStatisticsSnapshot,
    workers: crate::compiler::OptimizerWorkerCount,
    control: crate::compiler::SqlCompileControl,
    required_aggregations: &[novarocks_connector_api::connector::StatisticsRequiredAggregation],
    write_target_ordinal: novarocks_connector_types::WriteTargetOrdinal,
    pipeline_dop: novarocks_physical_plan::PipelineDopRequest,
) -> Result<
    (
        crate::planning::dml::DmlWriteCompletion,
        Box<[crate::compiler::ConnectorReadNeed]>,
    ),
    crate::compiler::SqlCompileError,
> {
    let decimal_overflow_policy = analyzed.analyzed.decimal_overflow_policy();
    crate::planning::dml::begin_final_connector_write_plan(
        crate::compiler::SqlOptimizeRequest::new(analyzed.analyzed, statistics, workers, control),
        analyzed.sink,
        write_target_ordinal,
        required_aggregations,
        &analyzed.settings,
        decimal_overflow_policy,
        pipeline_dop,
    )
}

/// Immutable inputs for the join-MV first-refresh terminal.  The snapshot is
/// already sealed by the compiler facade; the query is syntax only, not a
/// logical or physical planner graph.
pub struct SqlMvJoinFirstRefreshAnalyzeContext<'a> {
    pub canonical_query: Box<ast::Query>,
    pub rewrite_snapshot: crate::compiler::SqlImvRewriteSnapshotHandle,
    pub expected_root_hash_column: String,
    pub current_catalog: Option<String>,
    pub current_database: String,
    pub optimizer_settings: crate::compiler::SessionOptimizerSettings,
    pub environment: crate::compiler::SqlPlanningEnvironment,
    pub catalog: &'a dyn crate::compiler::SqlCatalogSnapshot,
    pub functions: &'a dyn crate::compiler::SqlFunctionCatalog,

    pub sealed_functions: std::sync::Arc<novarocks_functions::PureEngineFunctionCatalog>,
    pub constant_policy: novarocks_functions::ConstantValidation,
    pub control: crate::compiler::SqlCompileControl,
    pub sink: crate::planning::dml::DmlWritePlanInput,
}

pub struct SqlMvJoinFirstRefreshAnalyzed {
    analyzed: crate::compiler::SqlAnalyzedQuery,
    sink: crate::planning::dml::DmlWritePlanInput,
    settings: crate::compiler::SessionOptimizerSettings,
}

/// Compile the canonical join first-refresh query all the way to a sealed
/// connector-write plan.  SQL alone creates the hidden join key, validates
/// frozen lineage and physicalizes the resulting append projection.
pub fn analyze_join_first_refresh_connector_write(
    context: SqlMvJoinFirstRefreshAnalyzeContext<'_>,
) -> Result<SqlMvJoinFirstRefreshAnalyzed, crate::compiler::SqlCompileError> {
    let snapshot = context.rewrite_snapshot.snapshot();
    if !context.expected_root_hash_column.is_empty() {
        return Err(
            "non-aggregate join refresh cannot declare a hidden distribution key"
                .to_string()
                .into(),
        );
    }
    let settings = context.optimizer_settings.clone();
    let query = *context.canonical_query;
    let base_semantics = crate::sql_mode::SqlSemanticSettings::default();
    let sql_semantics = crate::sql_mode::query_sql_semantics(&base_semantics, &query)
        .map_err(crate::compiler::SqlCompileError::from)?;
    // Generated bindings and logical reentry retain the same request scope.
    // The immutable snapshot governs generated calls and logical reentry.
    context.control.check()?;
    let scoped_functions = context
        .functions
        .snapshot_with_execution(Arc::clone(&context.sealed_functions));
    let functions: &dyn crate::compiler::SqlFunctionCatalog = scoped_functions.as_ref();
    let request = plain_join_first_refresh_logical_request(
        query,
        context.current_catalog.clone(),
        context.current_database.clone(),
        context.optimizer_settings.clone(),
        context.environment,
        context.catalog,
        functions,
        Arc::clone(&context.sealed_functions),
        sql_semantics.clone(),
        context.constant_policy,
        context.control.clone(),
    );
    let logical_output = crate::compiler::SqlCompiler::analyze(request)?
        .into_complete()?
        .into_logical_output()
        .map_err(|_| {
            "join first-refresh logical intent did not produce logical SQL facts".to_string()
        })?;
    let mut plan = crate::planner::imv_rewrite::entrypoint::normalize_imv_rewrite_root_project(
        logical_output.logical_plan,
    );
    crate::planner::imv_rewrite::entrypoint::bind_definition_occurrences(&mut plan, snapshot)?;
    validate_join_payload(snapshot, &crate::planner::plan_output_columns(&plan)?)?;
    let logical_request = crate::compiler::SqlAnalyzeRequest::new_logical(
        plan,
        logical_output.factory,
        logical_output.root_semantics,
        crate::compiler::SqlCompileIntent::IcebergWrite {
            root_distribution: crate::compiler::RootDistributionRequirement::Any,
        },
        crate::compiler::SqlSessionContext {
            sql_semantics,
            current_catalog: context.current_catalog,
            current_database: context.current_database,
            optimizer_settings: context.optimizer_settings,
        },
        context.environment,
        Arc::clone(&context.sealed_functions),
        context.constant_policy,
        context.control,
    )
    .with_function_catalog(functions.snapshot());
    let analyzed = crate::compiler::SqlCompiler::analyze(logical_request)?.into_pending()?;
    Ok(SqlMvJoinFirstRefreshAnalyzed {
        analyzed,
        sink: context.sink,
        settings,
    })
}

pub fn compile_final_join_first_refresh_connector_write_plan(
    analyzed: SqlMvJoinFirstRefreshAnalyzed,
    statistics: &crate::planning::dml::DmlStatisticsSnapshot,
    workers: crate::compiler::OptimizerWorkerCount,
    control: crate::compiler::SqlCompileControl,
    required_aggregations: &[novarocks_connector_api::connector::StatisticsRequiredAggregation],
    write_target_ordinal: novarocks_connector_types::WriteTargetOrdinal,
    final_write: crate::planning::dml::DmlFinalWritePlanContext,
) -> Result<crate::compiler::SqlAuthoredPhysicalPlan, crate::compiler::SqlCompileError> {
    let decimal_overflow_policy = analyzed.analyzed.decimal_overflow_policy();
    crate::planning::dml::compile_final_connector_write_plan(
        crate::compiler::SqlOptimizeRequest::new(analyzed.analyzed, statistics, workers, control),
        analyzed.sink.require_input_drain(),
        write_target_ordinal,
        required_aggregations,
        &analyzed.settings,
        final_write,
        decimal_overflow_policy,
    )
}

pub fn begin_final_join_first_refresh_connector_write_plan(
    analyzed: SqlMvJoinFirstRefreshAnalyzed,
    statistics: &crate::planning::dml::DmlStatisticsSnapshot,
    workers: crate::compiler::OptimizerWorkerCount,
    control: crate::compiler::SqlCompileControl,
    required_aggregations: &[novarocks_connector_api::connector::StatisticsRequiredAggregation],
    write_target_ordinal: novarocks_connector_types::WriteTargetOrdinal,
    pipeline_dop: novarocks_physical_plan::PipelineDopRequest,
) -> Result<
    (
        crate::planning::dml::DmlWriteCompletion,
        Box<[crate::compiler::ConnectorReadNeed]>,
    ),
    crate::compiler::SqlCompileError,
> {
    let decimal_overflow_policy = analyzed.analyzed.decimal_overflow_policy();
    crate::planning::dml::begin_final_connector_write_plan(
        crate::compiler::SqlOptimizeRequest::new(analyzed.analyzed, statistics, workers, control),
        analyzed.sink.require_input_drain(),
        write_target_ordinal,
        required_aggregations,
        &analyzed.settings,
        decimal_overflow_policy,
        pipeline_dop,
    )
}

/// SQL-only change shape for an incremental join refresh.  The application
/// selects this from frozen connector observations; it cannot attach a planner
/// graph or mutate the sealed snapshot.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SqlMvJoinIncrementalRefreshMode {
    AppendOnly,
    Coalesce,
}

/// Frozen producer-route shape for an incremental refresh.  This is distinct
/// from the join rewrite mode: a coalesced join can still write a full row
/// delta, while an append-only refresh installs one append producer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SqlMvIncrementalWriteMode {
    FastAppend,
    RowDelta,
}

fn incremental_target_read_requirement(
    mode: SqlMvIncrementalWriteMode,
    snapshot: &crate::compiler::mv_rewrite::SqlImvRewriteSnapshot,
) -> Result<
    crate::planner::imv_rewrite::annotation::TargetReadRequirement,
    crate::compiler::SqlCompileError,
> {
    use crate::planner::imv_rewrite::annotation::TargetReadRequirement;
    match mode {
        SqlMvIncrementalWriteMode::FastAppend if snapshot.schema_contract.aggregate.is_some() => {
            Err(crate::compiler::SqlCompileError::InvalidRequest(
                "aggregate MV refresh cannot declare insert-only target access".into(),
            ))
        }
        SqlMvIncrementalWriteMode::FastAppend => Ok(TargetReadRequirement::NewOutputRowsOnly),
        SqlMvIncrementalWriteMode::RowDelta if snapshot.content_target.is_some() => {
            Ok(TargetReadRequirement::ContentRows)
        }
        SqlMvIncrementalWriteMode::RowDelta if snapshot.schema_contract.aggregate.is_some() => {
            Ok(TargetReadRequirement::ExistingRows)
        }
        SqlMvIncrementalWriteMode::RowDelta => {
            Err(crate::compiler::SqlCompileError::InvalidRequest(
                "non-aggregate row delta requires a frozen content target".into(),
            ))
        }
    }
}

/// Immutable inputs for the join-incremental change-stream terminal.  The
/// route facts are connector-signed values and the rewrite snapshot is opaque;
/// no logical/optimized plan, factory, mutable DAG, lease, or lifecycle state
/// can cross this API.
pub struct SqlMvJoinIncrementalRefreshAnalyzeContext<'a> {
    pub canonical_query: Box<ast::Query>,
    pub rewrite_snapshot: crate::compiler::SqlImvRewriteSnapshotHandle,
    pub join_mode: SqlMvJoinIncrementalRefreshMode,
    pub write_mode: SqlMvIncrementalWriteMode,
    pub routes: Vec<crate::planning::dml::DmlChangeStreamRoute>,
    pub current_catalog: Option<String>,
    pub current_database: String,
    pub optimizer_settings: crate::compiler::SessionOptimizerSettings,
    pub environment: crate::compiler::SqlPlanningEnvironment,
    pub catalog: &'a dyn crate::compiler::SqlCatalogSnapshot,
    pub functions: &'a dyn crate::compiler::SqlFunctionCatalog,

    pub sealed_functions: std::sync::Arc<novarocks_functions::PureEngineFunctionCatalog>,
    pub constant_policy: novarocks_functions::ConstantValidation,
    pub control: crate::compiler::SqlCompileControl,
}

pub type SqlMvJoinIncrementalRefreshAnalyzed = SqlMvIncrementalRefreshAnalyzed;

pub fn analyze_join_incremental_refresh_change_stream(
    context: SqlMvJoinIncrementalRefreshAnalyzeContext<'_>,
) -> Result<SqlMvJoinIncrementalRefreshAnalyzed, crate::compiler::SqlCompileError> {
    let snapshot = context.rewrite_snapshot.snapshot();
    validate_join_incremental_snapshot(snapshot)?;
    let validation = if snapshot.schema_contract.aggregate.is_some() {
        crate::compiler::SqlImvRewriteValidation::JoinAggregate
    } else {
        crate::compiler::SqlImvRewriteValidation::None
    };
    analyze_mv_incremental_refresh_change_stream(SqlMvIncrementalRefreshAnalyzeContext {
        canonical_query: context.canonical_query,
        imv_rewrite: crate::compiler::SqlImvPlanningInput::new(
            context.rewrite_snapshot,
            validation,
        ),
        write_mode: context.write_mode,
        routes: context.routes,
        current_catalog: context.current_catalog,
        current_database: context.current_database,
        environment: context.environment,
        catalog: context.catalog,
        functions: context.functions,
        sealed_functions: context.sealed_functions,
        constant_policy: context.constant_policy,
        control: context.control,
    })
}

pub fn compile_final_join_incremental_refresh_change_stream(
    analyzed: SqlMvJoinIncrementalRefreshAnalyzed,
    statistics: &crate::planning::dml::DmlStatisticsSnapshot,
    workers: crate::compiler::OptimizerWorkerCount,
    control: crate::compiler::SqlCompileControl,
    statistics_targets: Vec<crate::planning::dml::DmlChangeStreamStatisticsTarget>,
    shape: crate::planning::dml::DmlWritePlanShape,
    final_write: crate::planning::dml::DmlFinalWritePlanContext,
) -> Result<crate::planning::dml::DmlFinalChangeStreamPlan, crate::compiler::SqlCompileError> {
    compile_final_mv_incremental_refresh_change_stream(
        analyzed,
        statistics,
        workers,
        control,
        statistics_targets,
        shape,
        final_write,
    )
}

pub fn begin_final_join_incremental_refresh_change_stream(
    analyzed: SqlMvJoinIncrementalRefreshAnalyzed,
    statistics: &crate::planning::dml::DmlStatisticsSnapshot,
    workers: crate::compiler::OptimizerWorkerCount,
    control: crate::compiler::SqlCompileControl,
    statistics_targets: Vec<crate::planning::dml::DmlChangeStreamStatisticsTarget>,
    shape: crate::planning::dml::DmlWritePlanShape,
    pipeline_dop: novarocks_physical_plan::PipelineDopRequest,
) -> Result<
    (
        crate::planning::dml::DmlChangeStreamCompletion,
        Box<[crate::compiler::ConnectorReadNeed]>,
    ),
    crate::compiler::SqlCompileError,
> {
    begin_final_mv_incremental_refresh_change_stream(
        analyzed,
        statistics,
        workers,
        control,
        statistics_targets,
        shape,
        pipeline_dop,
    )
}

/// Immutable inputs for the canonical incremental-MV change-stream terminal.
/// The rewrite snapshot remains sealed inside [`SqlImvPlanningInput`], while
/// connector-signed route facts are bound only after SQL has produced the
/// complete change-stream producer.
pub struct SqlMvIncrementalRefreshAnalyzeContext<'a> {
    pub canonical_query: Box<ast::Query>,
    pub imv_rewrite: crate::compiler::SqlImvPlanningInput,
    pub write_mode: SqlMvIncrementalWriteMode,
    pub routes: Vec<crate::planning::dml::DmlChangeStreamRoute>,
    pub current_catalog: Option<String>,
    pub current_database: String,
    pub environment: crate::compiler::SqlPlanningEnvironment,
    pub catalog: &'a dyn crate::compiler::SqlCatalogSnapshot,
    pub functions: &'a dyn crate::compiler::SqlFunctionCatalog,

    pub sealed_functions: std::sync::Arc<novarocks_functions::PureEngineFunctionCatalog>,
    pub constant_policy: novarocks_functions::ConstantValidation,
    pub control: crate::compiler::SqlCompileControl,
}

pub struct SqlMvIncrementalRefreshAnalyzed {
    required_repair_scope:
        Option<crate::planner::physical::required_repair_scope::RequiredRepairScope>,
    analyzed: crate::compiler::SqlAnalyzedQuery,
    write_mode: SqlMvIncrementalWriteMode,
    routes: Vec<crate::planning::dml::DmlChangeStreamRoute>,
}

/// Attach the ordinary visible row-delta writer preparation to already signed
/// tuples, without synthesizing source occurrences for the state window.
pub fn analyze_mv_preweighted_content_change_stream(
    analyzed: crate::compiler::SqlAnalyzedQuery,
    target: &crate::compiler::SqlMvContentApplyTarget,
    routes: Vec<crate::planning::dml::DmlChangeStreamRoute>,
    control: &crate::compiler::SqlCompileControl,
) -> Result<SqlMvIncrementalRefreshAnalyzed, crate::compiler::SqlCompileError> {
    validate_join_incremental_routes(&routes)?;
    let analyzed = analyzed.into_mv_content_change_stream(target, control)?;
    Ok(SqlMvIncrementalRefreshAnalyzed {
        required_repair_scope: None,
        analyzed,
        write_mode: SqlMvIncrementalWriteMode::RowDelta,
        routes,
    })
}

/// Compile a canonical incremental MV query all the way to a sealed
/// change-stream plan. The canonical request keeps its former sealed
/// `ChangeStreamWrite` rewrite semantics: the SQL compiler consumes the IMV
/// input directly, then this terminal installs the connector effect projection
/// and writer topology before returning only a sealed distributed plan.
pub fn analyze_mv_incremental_refresh_change_stream(
    context: SqlMvIncrementalRefreshAnalyzeContext<'_>,
) -> Result<SqlMvIncrementalRefreshAnalyzed, crate::compiler::SqlCompileError> {
    validate_join_incremental_routes(&context.routes)?;
    let target_read =
        incremental_target_read_requirement(context.write_mode, context.imv_rewrite.snapshot())?;
    // Definition occurrences name canonical catalogs. Preserve that identity
    // through the captured catalog and the exact admitted-scan validator.
    let mut query = *context.canonical_query;
    if matches!(
        context.imv_rewrite.validation,
        crate::compiler::SqlImvRewriteValidation::Aggregate
            | crate::compiler::SqlImvRewriteValidation::JoinAggregate
    ) {
        alias_incremental_aggregate_group_key_projection(
            &mut query,
            context.imv_rewrite.snapshot(),
        )?;
    }
    let imv_rewrite = context
        .imv_rewrite
        .with_target_read_requirement(target_read);
    let request = canonical_incremental_change_stream_request(
        query,
        &imv_rewrite,
        context.current_catalog,
        context.current_database,
        context.environment,
        context.catalog,
        context.functions,
        Arc::clone(&context.sealed_functions),
        context.constant_policy,
        context.control,
    );
    let analyzed = crate::compiler::SqlCompiler::analyze(request)?.into_pending()?;
    Ok(SqlMvIncrementalRefreshAnalyzed {
        required_repair_scope: None,
        analyzed,
        write_mode: context.write_mode,
        routes: context.routes,
    })
}

pub fn compile_final_mv_incremental_refresh_change_stream(
    analyzed: SqlMvIncrementalRefreshAnalyzed,
    statistics: &crate::planning::dml::DmlStatisticsSnapshot,
    workers: crate::compiler::OptimizerWorkerCount,
    control: crate::compiler::SqlCompileControl,
    statistics_targets: Vec<crate::planning::dml::DmlChangeStreamStatisticsTarget>,
    shape: crate::planning::dml::DmlWritePlanShape,
    final_write: crate::planning::dml::DmlFinalWritePlanContext,
) -> Result<crate::planning::dml::DmlFinalChangeStreamPlan, crate::compiler::SqlCompileError> {
    if analyzed.required_repair_scope.is_some() {
        return Err(crate::compiler::SqlCompileError::InvalidRequest(
            "Scoped repair requires staged connector preparation".into(),
        ));
    }
    let constant_policy = analyzed.analyzed.constant_policy();
    let decimal_overflow_policy = analyzed.analyzed.decimal_overflow_policy();
    let compiled =
        crate::compiler::SqlCompiler::optimize(crate::compiler::SqlOptimizeRequest::new(
            analyzed.analyzed,
            statistics,
            workers,
            control.clone(),
        ))?
        .into_optimized_output()
        .map_err(|_| {
            "canonical incremental MV intent did not produce an optimized SQL plan".to_string()
        })?;
    let function_catalog = std::sync::Arc::clone(&compiled.function_catalog);
    let producer = add_join_incremental_change_stream_effect(
        compiled.optimized_tree,
        &compiled.change_stream,
        analyzed.write_mode,
        decimal_overflow_policy,
        compiled.function_catalog.as_ref(),
        &control,
    )?;
    let effect_output_ordinal = producer
        .output_columns
        .len()
        .checked_sub(1)
        .ok_or_else(|| "incremental MV change-stream producer has no effect output".to_string())?;
    crate::planning::dml::seal_final_change_stream_producer_with_effect_ordinal(
        producer,
        analyzed.routes,
        statistics_targets,
        effect_output_ordinal,
        function_catalog,
        compiled.sealed_functions,
        crate::planning::dml::DmlFinalChangeStreamSealContext {
            pre_expand_keyed_assert: None,
            shape,
            input_completion: novarocks_physical_plan::FragmentInputCompletion::MustDrain,
            final_write,
        },
        decimal_overflow_policy,
        constant_policy,
        &control,
    )
}

pub fn begin_final_mv_incremental_refresh_change_stream(
    analyzed: SqlMvIncrementalRefreshAnalyzed,
    statistics: &crate::planning::dml::DmlStatisticsSnapshot,
    workers: crate::compiler::OptimizerWorkerCount,
    control: crate::compiler::SqlCompileControl,
    statistics_targets: Vec<crate::planning::dml::DmlChangeStreamStatisticsTarget>,
    shape: crate::planning::dml::DmlWritePlanShape,
    pipeline_dop: novarocks_physical_plan::PipelineDopRequest,
) -> Result<
    (
        crate::planning::dml::DmlChangeStreamCompletion,
        Box<[crate::compiler::ConnectorReadNeed]>,
    ),
    crate::compiler::SqlCompileError,
> {
    let constant_policy = analyzed.analyzed.constant_policy();
    let decimal_overflow_policy = analyzed.analyzed.decimal_overflow_policy();
    let compiled =
        crate::compiler::SqlCompiler::optimize(crate::compiler::SqlOptimizeRequest::new(
            analyzed.analyzed,
            statistics,
            workers,
            control.clone(),
        ))?
        .into_optimized_output()
        .map_err(|_| {
            "canonical incremental MV intent did not produce an optimized SQL plan".to_string()
        })?;
    let producer = add_join_incremental_change_stream_effect(
        compiled.optimized_tree,
        &compiled.change_stream,
        analyzed.write_mode,
        decimal_overflow_policy,
        compiled.function_catalog.as_ref(),
        &control,
    )?;
    let effect_output_ordinal = producer
        .output_columns
        .len()
        .checked_sub(1)
        .ok_or_else(|| "incremental MV change-stream producer has no effect output".to_string())?;
    let (completion, needs) = crate::planning::dml::begin_final_change_stream_producer_with_scope(
        producer,
        analyzed.routes,
        statistics_targets,
        effect_output_ordinal,
        compiled.function_catalog,
        compiled.sealed_functions,
        None,
        shape,
        novarocks_physical_plan::FragmentInputCompletion::MustDrain,
        decimal_overflow_policy,
        constant_policy,
        analyzed.required_repair_scope,
        &control,
        pipeline_dop,
    )?;
    Ok((
        completion.with_policy_applied(compiled.policy_applied),
        needs,
    ))
}

fn canonical_incremental_change_stream_request<'a>(
    query: ast::Query,
    imv_rewrite: &'a crate::compiler::SqlImvPlanningInput,
    current_catalog: Option<String>,
    current_database: String,
    environment: crate::compiler::SqlPlanningEnvironment,
    catalog: &'a dyn crate::compiler::SqlCatalogSnapshot,
    functions: &'a dyn crate::compiler::SqlFunctionCatalog,
    sealed_functions: Arc<novarocks_functions::PureEngineFunctionCatalog>,

    constant_policy: novarocks_functions::ConstantValidation,
    control: crate::compiler::SqlCompileControl,
) -> crate::compiler::SqlAnalyzeRequest<'a> {
    crate::compiler::SqlAnalyzeRequest::new(
        crate::compiler::SqlStatementInput::parsed_query(Box::new(query)),
        crate::compiler::SqlCompileIntent::ChangeStreamWrite,
        crate::compiler::SqlSessionContext {
            sql_semantics: crate::sql_mode::SqlSemanticSettings::default(),
            current_catalog,
            current_database,
            optimizer_settings: crate::planning::dml::dml_change_stream_optimizer_settings(),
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

fn alias_incremental_aggregate_group_key_projection(
    query: &mut ast::Query,
    snapshot: &crate::compiler::mv_rewrite::SqlImvRewriteSnapshot,
) -> Result<(), String> {
    let (calls, layout) = snapshot.aggregate_shape_and_layout_for_execution()?;
    let ast::SetExpr::Select(select) = query.body.as_mut() else {
        return Err("aggregate MV incremental refresh SELECT body is required".to_string());
    };
    for (projection_index, output) in calls.visible_outputs.iter().enumerate() {
        let crate::mv_refresh::VisibleAggregateOutput::GroupKey(group_key_index) = output else {
            continue;
        };
        let visible_source_index = layout
            .group_key_source_indexes
            .get(*group_key_index)
            .ok_or_else(|| {
                format!("aggregate MV group key projection index {group_key_index} out of range")
            })?;
        let expected_name = &layout
            .visible_columns
            .get(*visible_source_index)
            .ok_or_else(|| {
                format!(
                    "aggregate MV group key visible source index {visible_source_index} out of range"
                )
            })?
            .name;
        let item = select.projection.get_mut(projection_index).ok_or_else(|| {
            format!("aggregate MV group key projection position {projection_index} is missing")
        })?;
        alias_incremental_select_projection_item(item, expected_name)?;
        if let Some(group_by) = &mut select.group_by
            && !group_by.distinct
            && let Some(group_expr) = group_by
                .elements
                .iter_mut()
                .filter_map(|element| {
                    if let ast::GroupingElement::Simple(simple) = element {
                        Some(simple.columns.iter_mut())
                    } else {
                        None
                    }
                })
                .flatten()
                .nth(*group_key_index)
        {
            *group_expr = ast::Expr::Identifier(incremental_alias_ident(expected_name));
        }
    }
    Ok(())
}

fn alias_incremental_select_projection_item(
    item: &mut ast::SelectItem,
    alias: &str,
) -> Result<(), String> {
    use ast::SelectItem;

    let alias = incremental_alias_ident(alias);
    match item {
        SelectItem::SingleColumn(column) => {
            if column.alias.is_none() {
                column.span = Span::new(0, 0);
            }
            column.alias = Some(alias);
            Ok(())
        }
        SelectItem::AllColumns(_) => {
            Err("aggregate MV group key projection cannot be a wildcard".to_string())
        }
    }
}

fn incremental_alias_ident(alias: &str) -> ast::Ident {
    let mut chars = alias.chars();
    let is_plain = chars
        .next()
        .map(|first| first.is_ascii_alphabetic() || first == '_')
        .unwrap_or(false)
        && chars.all(|ch| ch.is_ascii_alphanumeric() || ch == '_');
    if is_plain {
        ast::Ident {
            value: alias.to_string(),
            quoted: false,
            span: Span::new(0, 0),
        }
    } else {
        ast::Ident {
            value: alias.to_string(),
            quoted: true,
            span: Span::new(0, 0),
        }
    }
}

fn validate_join_incremental_routes(
    routes: &[crate::planning::dml::DmlChangeStreamRoute],
) -> Result<(), String> {
    if routes.is_empty() {
        return Err(
            "join incremental refresh requires at least one admitted writer route".to_string(),
        );
    }
    if routes.iter().any(|route| route.input_ordinals.is_empty()) {
        return Err(
            "join incremental refresh has an admitted writer route without inputs".to_string(),
        );
    }
    Ok(())
}

fn validate_join_incremental_snapshot(
    snapshot: &crate::compiler::mv_rewrite::SqlImvRewriteSnapshot,
) -> Result<(), String> {
    if snapshot.schema_contract.aggregate.is_some() {
        // Aggregate refresh consumes the independently bound logical join and
        // signed aggregate states. Equality reachability belongs to row-join
        // refresh and is not a zero-key aggregate join's execution contract.
        snapshot.aggregate_shape_and_layout_for_execution()?;
    } else {
        let join =
            snapshot.schema_contract.join.as_ref().ok_or_else(|| {
                "join incremental refresh snapshot has no join contract".to_string()
            })?;
        if join.predicates.is_empty() {
            return Err(
                "join incremental refresh snapshot has no join predicate facts".to_string(),
            );
        }
    }
    if snapshot.base_snapshots.len() < 2 {
        return Err(
            "join incremental refresh snapshot has fewer than two pinned bases".to_string(),
        );
    }
    Ok(())
}

pub(crate) struct BindingAuthority(());

fn add_join_incremental_change_stream_effect(
    optimized_tree: crate::optimizer::OptimizedOperatorNode,
    change_stream: &crate::planner::imv_rewrite::change_stream::ImvChangeStreamDescriptor,
    write_mode: SqlMvIncrementalWriteMode,
    decimal_overflow_policy: novarocks_scalar_types::DecimalOverflowPolicy,
    functions: &dyn crate::compiler::SqlFunctionCatalog,
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<crate::optimizer::OptimizedOperatorNode, crate::compiler::SqlCompileError> {
    control.checkpoint(novarocks_scalar_types::CompilePhase::Validate, 0)?;
    use crate::common::{CHANGE_OP_DELETE, LiteralValue};
    use crate::optimizer::operator::{ChangeEventOutputExpr, ChangeEventSpec};
    use crate::optimizer::scalar::{HashableLiteral, ScalarNode};
    use novarocks_connector_types::ConnectorRowMutationEffect;

    let content_apply = matches!(
        &optimized_tree.op,
        crate::optimizer::operator::Operator::PhysicalContentApply(_)
    );
    let output_columns = &optimized_tree.output_columns;
    let has_delete_branch = matches!(write_mode, SqlMvIncrementalWriteMode::RowDelta);
    let mut action_columns = output_columns.iter().filter(|column| {
        column
            .name
            .eq_ignore_ascii_case(crate::common::CHANGE_OP_COLUMN)
    });
    let action_output = action_columns.next().cloned();
    if action_columns.next().is_some() {
        return Err("IMV change-stream has ambiguous action output"
            .to_string()
            .into());
    }
    if has_delete_branch {
        let required = join_incremental_change_op_output(change_stream, output_columns)?;
        if action_output.as_ref().map(|column| column.column_id) != Some(required.column_id) {
            return Err(
                "IMV change-stream action output differs from its descriptor"
                    .to_string()
                    .into(),
            );
        }
    }
    let row_lineage_output = match write_mode {
        SqlMvIncrementalWriteMode::FastAppend => None,
        SqlMvIncrementalWriteMode::RowDelta => Some(
            join_incremental_output_by_name(
                output_columns,
                "_file",
                "reuse/fresh route target locator column",
            )?
            .clone(),
        ),
    };
    let effect_output = crate::analysis::OutputColumn {
        column_id: crate::column_id::ColumnId(
            output_columns
                .iter()
                .map(|column| column.column_id.0)
                .max()
                .unwrap_or(0)
                .checked_add(1)
                .ok_or_else(|| "IMV change-stream output column id overflowed".to_owned())?,
        ),
        name: crate::common::change_stream::ROW_MUTATION_EFFECT_COLUMN.to_string(),
        value_type: novarocks_scalar_types::FunctionValueType::new(
            arrow::datatypes::DataType::Int8,
            false,
        ),

        is_internal: true,
    };
    let mut arena = optimized_tree
        .execution_props
        .scalar_arena
        .as_ref()
        .ok_or_else(|| "IMV change-stream expansion requires a scalar arena".to_string())?
        .as_ref()
        .clone();

    // The old change-op column selects an event but is not a connector input.
    // Keep the signed input occurrences in their original order so connector
    // route ordinals still name the same fields after expansion.
    let mut routed_outputs = output_columns
        .iter()
        .filter(|column| {
            action_output
                .as_ref()
                .is_none_or(|action| column.column_id != action.column_id)
        })
        .cloned()
        .collect::<Vec<_>>();
    let assignments = routed_outputs
        .iter()
        .map(|column| {
            arena.remember_source_column_display(column.column_id, None, column.name.clone());
            Ok(ChangeEventOutputExpr {
                write_input: None,
                output_column_id: column.column_id,
                expr: Some(arena.intern_observed(
                    ScalarNode::ColumnRef(column.column_id),
                    column.value_type.clone(),
                    control,
                )?),
            })
        })
        .collect::<Result<Vec<_>, crate::compiler::SqlCompileError>>()?;

    if content_apply {
        let file = row_lineage_output.as_ref().ok_or_else(|| {
            "MV content application has no file locator for its delete route".to_owned()
        })?;
        let locator_ordinal = routed_outputs
            .iter()
            .position(|column| column.column_id == file.column_id)
            .ok_or_else(|| "MV content application lost its file locator".to_owned())?;
        let last_lineage_column_id = effect_output
            .column_id
            .0
            .checked_add(2)
            .ok_or_else(|| "MV content application lineage column id overflowed".to_owned())?;
        // The signed writer layout places the lineage fields before the file
        // locator. Leave them unassigned so Iceberg mints fresh lineage for
        // inserts. The delete route consumes the original locators only.
        let lineage = [
            (
                crate::common::ICEBERG_ROW_ID_COL,
                last_lineage_column_id - 1,
            ),
            (
                crate::common::ICEBERG_LAST_UPDATED_SEQ_COL,
                last_lineage_column_id,
            ),
        ]
        .map(|(name, id)| crate::analysis::OutputColumn {
            column_id: crate::column_id::ColumnId(id),
            name: name.to_string(),
            value_type: novarocks_scalar_types::FunctionValueType::new(
                arrow::datatypes::DataType::Int64,
                true,
            ),
            is_internal: true,
        });
        routed_outputs.splice(locator_ordinal..locator_ordinal, lineage);
    }

    let not_deleted = action_output
        .as_ref()
        .filter(|_| has_delete_branch)
        .map(|action| {
            let action_ref = arena.intern_observed(
                ScalarNode::ColumnRef(action.column_id),
                action.value_type.clone(),
                control,
            )?;
            let delete = arena.intern_observed(
                ScalarNode::Literal(HashableLiteral(LiteralValue::Int(CHANGE_OP_DELETE as i64))),
                (action.value_type.clone())
                    .with_nullable(false)
                    .expect("valid value root nullability transform"),
                control,
            )?;
            let is_delete = crate::optimizer::scalar::intern_scalar_operator(
                functions,
                &mut arena,
                novarocks_scalar_types::OperatorFunction::Equal,
                [action_ref, delete],
                decimal_overflow_policy,
                control,
            )?;
            let operator = novarocks_scalar_types::OperatorFunction::BooleanNot;
            let arguments = [crate::optimizer::scalar::function_argument(
                &arena, is_delete, control,
            )?];
            let resolved = functions.resolve_scalar_operator_binding(
                operator,
                novarocks_functions::FunctionBindingRequest {
                    arguments: &arguments,
                    logical_argument_count: arguments.len(),
                    expected_result_type: None,
                },
                control,
            )?;
            let binding = crate::binding::SqlFunctionBinding::from_plan(
                crate::binding::PlanBindingAuthority::MvRefresh(BindingAuthority(())),
                resolved,
                decimal_overflow_policy,
            );
            let novarocks_functions::FunctionResultType::Scalar(result) =
                &binding.selected.result_type
            else {
                return Err("Boolean NOT requires a scalar result".to_owned().into());
            };
            let result = result.clone();
            let is_not_delete = arena.intern_observed(
                ScalarNode::FunctionCall {
                    name: operator.catalog_name().to_owned(),
                    args: vec![is_delete],
                    distinct: false,
                    volatility: binding.semantics.volatility,
                    binding,
                },
                result,
                control,
            )?;
            Ok::<_, crate::compiler::SqlCompileError>((is_delete, is_not_delete))
        })
        .transpose()?;

    let mut events = Vec::with_capacity(3);
    if let Some((is_delete, _)) = not_deleted {
        events.push(ChangeEventSpec {
            predicate: Some(is_delete),
            effect: ConnectorRowMutationEffect::Delete,
            assignments: assignments.clone(),
        });
    }
    let surviving = not_deleted.map(|(_, is_not_delete)| is_not_delete);
    match row_lineage_output {
        // Every surviving row is new output appended beside what is already
        // published.
        None => events.push(ChangeEventSpec {
            predicate: surviving,
            effect: ConnectorRowMutationEffect::Insert,
            assignments,
        }),
        // A surviving row either lands where no published row stands, or
        // replaces the one its lineage names.
        Some(lineage) => {
            let lineage_ref = arena.intern_observed(
                ScalarNode::ColumnRef(lineage.column_id),
                lineage.value_type.clone(),
                control,
            )?;
            let is_fresh = arena.intern_observed(
                ScalarNode::IsNull {
                    child: lineage_ref,
                    negated: false,
                },
                novarocks_scalar_types::FunctionValueType::new(
                    arrow::datatypes::DataType::Boolean,
                    false,
                ),
                control,
            )?;
            let is_existing = arena.intern_observed(
                ScalarNode::IsNull {
                    child: lineage_ref,
                    negated: true,
                },
                novarocks_scalar_types::FunctionValueType::new(
                    arrow::datatypes::DataType::Boolean,
                    false,
                ),
                control,
            )?;
            events.push(ChangeEventSpec {
                predicate: Some(conjoin(&mut arena, surviving, is_fresh, control)?),
                effect: ConnectorRowMutationEffect::Insert,
                assignments: assignments.clone(),
            });
            if !content_apply {
                events.push(ChangeEventSpec {
                    predicate: Some(conjoin(&mut arena, surviving, is_existing, control)?),
                    effect: ConnectorRowMutationEffect::Replace,
                    assignments,
                });
            }
        }
    }

    arena.remember_project_output_display(
        effect_output.column_id,
        None,
        effect_output.name.clone(),
    );
    // The incremental producer joins old and new target rows. Its output
    // port must admit NULL from either absent side; each event predicate and
    // the writer decide whether a particular row can be published.
    let mut expanded_columns = routed_outputs;
    for column in &mut expanded_columns {
        column.value_type = column
            .value_type
            .with_nullable(true)
            .expect("validated root NULL contract");
    }
    expanded_columns.push(effect_output.clone());
    crate::planning::dml::build_change_expand(
        optimized_tree,
        arena,
        expanded_columns,
        effect_output.column_id,
        events,
    )
    .map_err(crate::compiler::SqlCompileError::Compilation)
}

/// `left AND right`, or `right` alone when there is no left side.
fn conjoin(
    arena: &mut crate::optimizer::scalar::ScalarArena,
    left: Option<crate::optimizer::scalar::ScalarId>,
    right: crate::optimizer::scalar::ScalarId,
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<crate::optimizer::scalar::ScalarId, crate::compiler::SqlCompileError> {
    match left {
        None => Ok(right),
        Some(left) => arena.intern_observed(
            crate::optimizer::scalar::ScalarNode::BooleanConnective {
                op: crate::common::BooleanOp::And,
                left,
                right,
            },
            novarocks_scalar_types::FunctionValueType::new(
                arrow::datatypes::DataType::Boolean,
                false,
            ),
            control,
        ),
    }
}

fn join_incremental_change_op_output(
    change_stream: &crate::planner::imv_rewrite::change_stream::ImvChangeStreamDescriptor,
    output_columns: &[crate::analysis::OutputColumn],
) -> Result<crate::analysis::OutputColumn, String> {
    if let Some(aggregate) = change_stream.aggregate() {
        return join_incremental_output_by_column_id(
            output_columns,
            aggregate.action_column_id,
            "aggregate change-stream action column",
        )
        .cloned();
    }
    join_incremental_output_by_name(
        output_columns,
        crate::common::CHANGE_OP_COLUMN,
        "change-stream action column",
    )
    .cloned()
}

fn join_incremental_output_by_column_id<'a>(
    output_columns: &'a [crate::analysis::OutputColumn],
    column_id: crate::column_id::ColumnId,
    label: &str,
) -> Result<&'a crate::analysis::OutputColumn, String> {
    let matches = output_columns
        .iter()
        .filter(|column| column.column_id == column_id)
        .collect::<Vec<_>>();
    match matches.as_slice() {
        [column] => Ok(column),
        [] => Err(format!(
            "IMV change-stream {label} ColumnId({}) not found",
            column_id.0
        )),
        _ => Err(format!(
            "IMV change-stream {label} ColumnId({}) is ambiguous",
            column_id.0
        )),
    }
}

fn join_incremental_output_by_name<'a>(
    output_columns: &'a [crate::analysis::OutputColumn],
    name: &str,
    label: &str,
) -> Result<&'a crate::analysis::OutputColumn, String> {
    let matches = output_columns
        .iter()
        .filter(|column| column.name.eq_ignore_ascii_case(name))
        .collect::<Vec<_>>();
    match matches.as_slice() {
        [column] => Ok(column),
        [] => Err(format!(
            "IMV change-stream {label} `{name}` not found in plan output"
        )),
        _ => Err(format!(
            "IMV change-stream {label} `{name}` is ambiguous in plan output"
        )),
    }
}

/// Deliberately builds a plain `LogicalOnly` request.  The sealed rewrite
/// snapshot is consumed only after canonical planning to construct the join
/// append descriptor; injecting it here would silently change the prior Core
/// canonical-query semantics.
#[expect(
    clippy::too_many_arguments,
    reason = "These are distinct frozen SQL planning facts and grouping them would obscure the compiler boundary."
)]
fn plain_join_first_refresh_logical_request<'a>(
    query: ast::Query,
    current_catalog: Option<String>,
    current_database: String,
    optimizer_settings: crate::compiler::SessionOptimizerSettings,
    environment: crate::compiler::SqlPlanningEnvironment,
    catalog: &'a dyn crate::compiler::SqlCatalogSnapshot,
    functions: &'a dyn crate::compiler::SqlFunctionCatalog,
    sealed_functions: Arc<novarocks_functions::PureEngineFunctionCatalog>,

    sql_semantics: crate::sql_mode::SqlSemanticSettings,
    constant_policy: novarocks_functions::ConstantValidation,
    control: crate::compiler::SqlCompileControl,
) -> crate::compiler::SqlAnalyzeRequest<'a> {
    crate::compiler::SqlAnalyzeRequest::new(
        crate::compiler::SqlStatementInput::parsed_query(Box::new(query)),
        crate::compiler::SqlCompileIntent::LogicalOnly,
        crate::compiler::SqlSessionContext {
            sql_semantics,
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
}

fn validate_join_payload(
    snapshot: &crate::compiler::mv_rewrite::SqlImvRewriteSnapshot,
    payload_columns: &[crate::analysis::OutputColumn],
) -> Result<(), String> {
    let expected = &snapshot.schema_contract.target.visible_columns;
    if payload_columns.len() != expected.len() {
        return Err(
            "join first-refresh payload count does not match the sealed target contract"
                .to_string(),
        );
    }
    for (actual, expected) in payload_columns.iter().zip(expected) {
        if !actual.name.eq_ignore_ascii_case(&expected.output_name) {
            return Err(format!(
                "join first-refresh payload column `{}` does not match target `{}`",
                actual.name, expected.output_name
            ));
        }
    }
    Ok(())
}

impl MvFirstRefreshPhysicalQuery {
    pub(crate) fn root_hash_column(&self) -> &str {
        &self.root_hash_column
    }
}

/// Validated logical shape of a first-refresh append.  All variants have one
/// empty target and therefore one sealed primary append cohort.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[allow(
    dead_code,
    reason = "The validated first-refresh shapes are retained until application-side refresh admission consumes them."
)]
pub(crate) enum MvFirstRefreshShape {
    Projection,
    UnionProjection,
    Aggregate,
    FanInAggregate,
    BranchUnionAggregate,
    Join,
    JoinAggregate,
    ComposedAggregate,
}

/// Target facts frozen before a first-refresh writer is admitted.  It carries
/// Arrow schema and field identities, never an Iceberg table/client or a
/// connector decoder.
/// Opaque, value-only target facts for first-refresh SQL shaping.
///
/// This is deliberately not an IMV planner graph: Core may construct it from
/// already frozen target facts, but it contains neither connector authority nor
/// a mutable planner tree.
#[derive(Clone)]
pub struct MvFirstRefreshTargetContract {
    schema: SchemaRef,
    field_ids: Vec<i32>,
    partition_spec_id: i32,
    hidden_hash_key: String,
}

impl MvFirstRefreshTargetContract {
    pub fn try_new(
        schema: SchemaRef,
        field_ids: Vec<i32>,
        partition_spec_id: i32,
        hidden_hash_key: String,
    ) -> Result<Self, String> {
        if schema.fields().is_empty()
            || schema.fields().len() != field_ids.len()
            || field_ids.iter().any(|field_id| *field_id <= 0)
            || field_ids.iter().collect::<BTreeSet<_>>().len() != field_ids.len()
            || partition_spec_id < 0
        {
            return Err("invalid MV first-refresh target physical contract".to_string());
        }
        Ok(Self {
            schema,
            field_ids,
            partition_spec_id,
            hidden_hash_key,
        })
    }

    pub fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    pub fn field_ids(&self) -> &[i32] {
        &self.field_ids
    }

    pub const fn partition_spec_id(&self) -> i32 {
        self.partition_spec_id
    }

    pub fn hidden_hash_key(&self) -> &str {
        &self.hidden_hash_key
    }

    /// Verify connector-observed target facts before a deferred writer is
    /// activated. This is value-only so the SQL contract retains neither a
    /// catalog handle nor a connector codec.
    pub(crate) fn validate_observed(
        &self,
        schema: &Schema,
        field_ids: &[i32],
        partition_spec_id: i32,
    ) -> Result<(), String> {
        if schema != self.schema.as_ref()
            || field_ids != self.field_ids
            || partition_spec_id != self.partition_spec_id
        {
            return Err(
                "MV first-refresh target physical contract drifted after preparation".to_string(),
            );
        }
        if !self.hidden_hash_key.is_empty()
            && !self
                .schema
                .fields()
                .iter()
                .any(|field| field.name() == &self.hidden_hash_key)
        {
            return Err(
                "MV first-refresh target contract has no hidden hash key field".to_string(),
            );
        }
        Ok(())
    }

    fn validate_for_artifact(&self) -> Result<(), String> {
        self.validate_observed(
            self.schema.as_ref(),
            &self.field_ids,
            self.partition_spec_id,
        )
    }
}

/// Closed source-shaping choices for a first-refresh SQL artifact.
///
/// These values contain copied SQL syntax and Arrow type facts only.  They
/// cannot carry a planner tree, catalog/connector handle, lease, or lifecycle
/// state into the SQL compiler.
pub enum SqlMvFirstRefreshArtifactShape {
    Projection,
    UnionProjection {
        branch_count: usize,
    },
    Aggregate {
        calls: crate::planning::mv::SqlMvAggregateCalls,
        aggregate_input_types: Vec<Option<DataType>>,
    },
    FanInAggregate {
        calls: crate::planning::mv::SqlMvAggregateCalls,
        aggregate_input_types: Vec<Option<DataType>>,
    },
    BranchUnionAggregate {
        branch_count: usize,
        calls: crate::planning::mv::SqlMvAggregateCalls,
    },
}

/// Facts-only builder for the move-only first-refresh SQL artifact.
///
/// Core supplies immutable, already-admitted target and snapshot facts. SQL
/// alone selects the private state-shaping path and verifies that its root
/// distribution matches the frozen target contract.
pub struct SqlMvFirstRefreshArtifactBuilder {
    select_query: ast::Query,
    pin: SqlMvSnapshotPin,
    current_catalog: Option<String>,
    current_database: String,
    target_contract: MvFirstRefreshTargetContract,
    shape: SqlMvFirstRefreshArtifactShape,
}

impl SqlMvFirstRefreshArtifactBuilder {
    pub fn try_new(
        select_query: ast::Query,
        pin: SqlMvSnapshotPin,
        current_catalog: Option<String>,
        current_database: String,
        target_contract: MvFirstRefreshTargetContract,
        shape: SqlMvFirstRefreshArtifactShape,
    ) -> Result<Self, String> {
        if current_database.trim().is_empty() {
            return Err("invalid MV first-refresh artifact facts".to_string());
        }
        target_contract.validate_for_artifact()?;
        match &shape {
            SqlMvFirstRefreshArtifactShape::UnionProjection { branch_count }
            | SqlMvFirstRefreshArtifactShape::BranchUnionAggregate { branch_count, .. }
                if *branch_count == 0 =>
            {
                return Err("MV first-refresh branch count must be non-zero".to_string());
            }
            _ => {}
        }
        Ok(Self {
            select_query,
            pin,
            current_catalog,
            current_database,
            target_contract,
            shape,
        })
    }

    pub fn build(self) -> Result<SqlMvFirstRefreshArtifact, String> {
        let current_catalog = self.current_catalog.as_deref();
        let target_schema = self.target_contract.schema();
        let mut physical = match &self.shape {
            SqlMvFirstRefreshArtifactShape::Projection => {
                prepare_projection_first_refresh_write_sql(
                    &self.select_query,
                    &self.pin,
                    current_catalog,
                    &self.current_database,
                )?
            }
            SqlMvFirstRefreshArtifactShape::UnionProjection { branch_count } => {
                prepare_union_projection_first_refresh_write_sql(
                    &self.select_query,
                    *branch_count,
                    &self.pin,
                    current_catalog,
                    &self.current_database,
                )?
            }
            SqlMvFirstRefreshArtifactShape::Aggregate {
                calls,
                aggregate_input_types,
            } => {
                let calls = private_aggregate_calls(calls)?;
                prepare_aggregate_first_refresh_write_sql_with_target_schema_and_input_types(
                    &self.select_query,
                    &calls,
                    &self.pin,
                    current_catalog,
                    &self.current_database,
                    Some(target_schema),
                    Some(aggregate_input_types),
                )?
            }
            SqlMvFirstRefreshArtifactShape::FanInAggregate {
                calls,
                aggregate_input_types,
            } => {
                let calls = private_aggregate_calls(calls)?;
                prepare_fan_in_aggregate_first_refresh_write_sql_with_target_schema_and_input_types(
                    &self.select_query,
                    &calls,
                    &self.pin,
                    current_catalog,
                    &self.current_database,
                    Some(target_schema),
                    Some(aggregate_input_types),
                )?
            }
            SqlMvFirstRefreshArtifactShape::BranchUnionAggregate {
                branch_count,
                calls,
            } => {
                let calls = private_aggregate_calls(calls)?;
                prepare_branch_union_aggregate_first_refresh_write_sql_with_target_schema(
                    &self.select_query,
                    *branch_count,
                    &calls,
                    &self.pin,
                    current_catalog,
                    &self.current_database,
                    Some(target_schema),
                )?
            }
        };
        validate_root_distribution(
            &first_refresh_distribution(physical.root_hash_column()),
            physical.root_hash_column(),
            self.target_contract.hidden_hash_key(),
        )?;
        physical.captured_sources = self.pin.uses_captured_sources();
        Ok(physical)
    }
}

fn private_aggregate_calls(
    calls: &crate::planning::mv::SqlMvAggregateCalls,
) -> Result<SqlAggregateCalls, String> {
    use crate::mv_refresh::aggregate_shape::{
        SqlAggregateCall, SqlAggregateGroupKey, SqlAggregateInput,
    };
    use crate::planning::mv::AggregateInput;

    Ok(SqlAggregateCalls {
        group_keys: calls
            .group_keys
            .iter()
            .map(|key| SqlAggregateGroupKey {
                output_name: key.output_name.clone(),
                expr: key.expr.clone(),
            })
            .collect(),
        aggregates: calls
            .aggregates
            .iter()
            .map(|aggregate| {
                Ok(SqlAggregateCall {
                    output_name: aggregate.output_name.clone(),
                    function: aggregate.function.try_into()?,
                    input: match &aggregate.input {
                        AggregateInput::Star => SqlAggregateInput::Star,
                        AggregateInput::Expr(expr) => SqlAggregateInput::Expr(expr.clone()),
                    },
                })
            })
            .collect::<Result<Vec<_>, String>>()?,
        visible_outputs: calls.visible_outputs.clone(),
    })
}

pub(crate) fn prepare_projection_first_refresh_write_sql(
    select_query: &ast::Query,
    pin: &SqlMvSnapshotPin,
    current_catalog: Option<&str>,
    current_database: &str,
) -> Result<SqlMvFirstRefreshArtifact, String> {
    let query =
        prepare_projection_full_read_sql(select_query, pin, current_catalog, current_database)?;
    Ok(SqlMvFirstRefreshArtifact::from_physical(
        MvFirstRefreshPhysicalQuery {
            query: Box::new(query),
            root_hash_column: String::new(),
        },
    ))
}

pub(crate) fn prepare_union_projection_first_refresh_write_sql(
    select_query: &ast::Query,
    branch_count: usize,
    pin: &SqlMvSnapshotPin,
    current_catalog: Option<&str>,
    current_database: &str,
) -> Result<SqlMvFirstRefreshArtifact, String> {
    let query = prepare_union_projection_full_read_sql(
        select_query,
        branch_count,
        pin,
        current_catalog,
        current_database,
    )?;
    Ok(SqlMvFirstRefreshArtifact::from_physical(
        MvFirstRefreshPhysicalQuery {
            query: Box::new(query),
            root_hash_column: String::new(),
        },
    ))
}

#[allow(
    dead_code,
    reason = "The aggregate first-refresh SQL builder is retained for the staged application handoff."
)]
pub(crate) fn prepare_aggregate_first_refresh_write_sql(
    select_query: &ast::Query,
    calls: &SqlAggregateCalls,
    pin: &SqlMvSnapshotPin,
    current_catalog: Option<&str>,
    current_database: &str,
) -> Result<SqlMvFirstRefreshArtifact, String> {
    prepare_aggregate_first_refresh_write_sql_with_target_schema(
        select_query,
        calls,
        pin,
        current_catalog,
        current_database,
        None,
    )
}

#[allow(
    dead_code,
    reason = "The schema-aware aggregate builder is retained for the staged first-refresh handoff."
)]
pub(crate) fn prepare_aggregate_first_refresh_write_sql_with_target_schema(
    select_query: &ast::Query,
    calls: &SqlAggregateCalls,
    pin: &SqlMvSnapshotPin,
    current_catalog: Option<&str>,
    current_database: &str,
    target_schema: Option<&Schema>,
) -> Result<SqlMvFirstRefreshArtifact, String> {
    prepare_aggregate_first_refresh_write_sql_with_target_schema_and_input_types(
        select_query,
        calls,
        pin,
        current_catalog,
        current_database,
        target_schema,
        None,
    )
}

pub(crate) fn prepare_aggregate_first_refresh_write_sql_with_target_schema_and_input_types(
    select_query: &ast::Query,
    calls: &SqlAggregateCalls,
    pin: &SqlMvSnapshotPin,
    current_catalog: Option<&str>,
    current_database: &str,
    target_schema: Option<&Schema>,
    aggregate_input_types: Option<&[Option<DataType>]>,
) -> Result<SqlMvFirstRefreshArtifact, String> {
    let state_query = prepare_aggregate_first_refresh_state_sql(
        select_query,
        calls,
        pin,
        current_catalog,
        current_database,
    )?;
    let query = aggregate_physical_query(
        state_query,
        calls,
        None,
        target_schema,
        aggregate_input_types,
    )?;
    Ok(SqlMvFirstRefreshArtifact::from_physical(
        MvFirstRefreshPhysicalQuery {
            query: Box::new(query),
            root_hash_column: SQL_MV_ROW_ID_COLUMN.to_string(),
        },
    ))
}

/// Fan-in aggregate first refresh uses the same state-shaped physical project
/// as a single aggregate.  The canonical SELECT already contains the pinned
/// UNION ALL input, so keeping this as a separate entry point makes the shape
/// contract explicit without reintroducing a coordinator materialization phase.
#[allow(
    dead_code,
    reason = "The fan-in aggregate builder is retained for the staged first-refresh handoff."
)]
pub(crate) fn prepare_fan_in_aggregate_first_refresh_write_sql(
    select_query: &ast::Query,
    calls: &SqlAggregateCalls,
    pin: &SqlMvSnapshotPin,
    current_catalog: Option<&str>,
    current_database: &str,
) -> Result<SqlMvFirstRefreshArtifact, String> {
    prepare_fan_in_aggregate_first_refresh_write_sql_with_target_schema(
        select_query,
        calls,
        pin,
        current_catalog,
        current_database,
        None,
    )
}

#[allow(
    dead_code,
    reason = "The schema-aware fan-in builder is retained for the staged first-refresh handoff."
)]
pub(crate) fn prepare_fan_in_aggregate_first_refresh_write_sql_with_target_schema(
    select_query: &ast::Query,
    calls: &SqlAggregateCalls,
    pin: &SqlMvSnapshotPin,
    current_catalog: Option<&str>,
    current_database: &str,
    target_schema: Option<&Schema>,
) -> Result<SqlMvFirstRefreshArtifact, String> {
    prepare_fan_in_aggregate_first_refresh_write_sql_with_target_schema_and_input_types(
        select_query,
        calls,
        pin,
        current_catalog,
        current_database,
        target_schema,
        None,
    )
}

pub(crate) fn prepare_fan_in_aggregate_first_refresh_write_sql_with_target_schema_and_input_types(
    select_query: &ast::Query,
    calls: &SqlAggregateCalls,
    pin: &SqlMvSnapshotPin,
    current_catalog: Option<&str>,
    current_database: &str,
    target_schema: Option<&Schema>,
    aggregate_input_types: Option<&[Option<DataType>]>,
) -> Result<SqlMvFirstRefreshArtifact, String> {
    prepare_aggregate_first_refresh_write_sql_with_target_schema_and_input_types(
        select_query,
        calls,
        pin,
        current_catalog,
        current_database,
        target_schema,
        aggregate_input_types,
    )
}

/// A composed aggregate (for example aggregate-over-join) is still one
/// state-shaped SELECT.  Its join/fan-in relationship lives below the common
/// aggregate project and therefore remains BE-owned all the way to the
/// connector writer.
#[allow(
    dead_code,
    reason = "The composed aggregate builder is retained for the staged first-refresh handoff."
)]
pub(crate) fn prepare_composed_aggregate_first_refresh_write_sql(
    select_query: &ast::Query,
    calls: &SqlAggregateCalls,
    pin: &SqlMvSnapshotPin,
    current_catalog: Option<&str>,
    current_database: &str,
) -> Result<SqlMvFirstRefreshArtifact, String> {
    prepare_aggregate_first_refresh_write_sql(
        select_query,
        calls,
        pin,
        current_catalog,
        current_database,
    )
}

#[allow(
    dead_code,
    reason = "The branch-union aggregate builder is retained for the staged first-refresh handoff."
)]
pub(crate) fn prepare_branch_union_aggregate_first_refresh_write_sql(
    select_query: &ast::Query,
    branch_count: usize,
    first_branch_calls: &SqlAggregateCalls,
    pin: &SqlMvSnapshotPin,
    current_catalog: Option<&str>,
    current_database: &str,
) -> Result<SqlMvFirstRefreshArtifact, String> {
    prepare_branch_union_aggregate_first_refresh_write_sql_with_target_schema(
        select_query,
        branch_count,
        first_branch_calls,
        pin,
        current_catalog,
        current_database,
        None,
    )
}

pub(crate) fn prepare_branch_union_aggregate_first_refresh_write_sql_with_target_schema(
    select_query: &ast::Query,
    branch_count: usize,
    first_branch_calls: &SqlAggregateCalls,
    pin: &SqlMvSnapshotPin,
    current_catalog: Option<&str>,
    current_database: &str,
    target_schema: Option<&Schema>,
) -> Result<SqlMvFirstRefreshArtifact, String> {
    let branches = prepare_branch_union_aggregate_first_refresh_state_sqls(
        select_query,
        branch_count,
        first_branch_calls,
        pin,
        current_catalog,
        current_database,
    )?;
    let bodies = branches
        .into_iter()
        .enumerate()
        .map(|(branch_index, (calls, state_query))| {
            validate_branch_aggregate_contract(branch_index, &calls, first_branch_calls)?;
            let branch_id = i32::try_from(branch_index).map_err(|_| {
                format!("MV first-refresh branch index {branch_index} exceeds Int32")
            })?;
            let query = aggregate_physical_query(
                state_query,
                &calls,
                Some(branch_id),
                target_schema,
                None,
            )?;
            Ok(query.body.into_inner())
        })
        .collect::<Result<Vec<_>, String>>()?;
    let query = build::query(build::union_all(bodies).map_err(|error| error.to_string())?);
    Ok(SqlMvFirstRefreshArtifact::from_physical(
        MvFirstRefreshPhysicalQuery {
            query: Box::new(query),
            root_hash_column: SQL_MV_ROW_ID_COLUMN.to_string(),
        },
    ))
}

fn prepare_aggregate_first_refresh_state_sql(
    select_query: &ast::Query,
    calls: &SqlAggregateCalls,
    pin: &SqlMvSnapshotPin,
    current_catalog: Option<&str>,
    current_database: &str,
) -> Result<ast::Query, String> {
    let state_query = rewrite_select_sql_for_state(select_query, calls)?;
    pin_state_sql(&state_query, pin, current_catalog, current_database)
}

fn prepare_branch_union_aggregate_first_refresh_state_sqls(
    select_query: &ast::Query,
    branch_count: usize,
    first_branch_calls: &SqlAggregateCalls,
    pin: &SqlMvSnapshotPin,
    current_catalog: Option<&str>,
    current_database: &str,
) -> Result<Vec<(SqlAggregateCalls, ast::Query)>, String> {
    branch_union_queries(
        select_query,
        branch_count,
        pin,
        current_catalog,
        current_database,
    )?
    .into_iter()
    .enumerate()
    .map(|(branch_index, branch_query)| {
        let branch_calls = SqlAggregateCalls::extract(&branch_query)?;
        if branch_index == 0 && &branch_calls != first_branch_calls {
            return Err(
                "branch UNION ALL aggregate first branch calls drifted from the validated contract"
                    .to_string(),
            );
        }
        let state_query = rewrite_select_sql_for_state(&branch_query, &branch_calls)?;
        Ok((branch_calls, state_query))
    })
    .collect()
}

fn aggregate_physical_query(
    state_query: ast::Query,
    calls: &SqlAggregateCalls,
    branch_id: Option<i32>,
    target_schema: Option<&Schema>,
    aggregate_input_types: Option<&[Option<DataType>]>,
) -> Result<ast::Query, String> {
    let mut projection = Vec::with_capacity(
        1 + calls.visible_outputs.len()
            + calls.aggregates.len()
            + calls
                .aggregates
                .iter()
                .filter(|aggregate| aggregate.function == StateCombinator::Avg)
                .count()
            + usize::from(branch_id.is_some()),
    );
    let group_key_refs = calls
        .group_keys
        .iter()
        .map(|key| qualified_column("state", &key.output_name))
        .collect::<Vec<_>>();
    projection.push(aggregate_projection_item(
        build::function(
            build::object_name(vec![build::ident("mv_group_row_id", false)])
                .map_err(|error| error.to_string())?,
            group_key_refs,
        ),
        SQL_MV_ROW_ID_COLUMN,
    ));
    for output in &calls.visible_outputs {
        match output {
            VisibleAggregateOutput::GroupKey(group_key_index) => {
                let key = calls.group_keys.get(*group_key_index).ok_or_else(|| {
                    format!("MV first-refresh group key index {group_key_index} out of range")
                })?;
                projection.push(aggregate_projection_item(
                    qualified_column("state", &key.output_name),
                    &key.output_name,
                ));
            }
            VisibleAggregateOutput::Aggregate(aggregate_index) => {
                let aggregate = calls.aggregates.get(*aggregate_index).ok_or_else(|| {
                    format!("MV first-refresh aggregate index {aggregate_index} out of range")
                })?;
                let witness = if matches!(
                    aggregate.function,
                    StateCombinator::Sum | StateCombinator::Min | StateCombinator::Max
                ) {
                    target_schema
                        .and_then(|schema| {
                            schema
                                .fields()
                                .iter()
                                .find(|field| field.name() == &aggregate.output_name)
                        })
                        .map(|field| aggregate_visible_type_witness(field.data_type()))
                        .transpose()?
                } else {
                    None
                };
                let arguments = if aggregate.function == StateCombinator::Avg {
                    let mut arguments = vec![
                        qualified_column(
                            "state",
                            &avg_sum_state_column_name(&aggregate.output_name),
                        ),
                        qualified_column(
                            "state",
                            &avg_count_state_column_name(&aggregate.output_name),
                        ),
                    ];
                    let input_type = aggregate_input_types
                        .and_then(|types| types.get(*aggregate_index))
                        .and_then(Option::as_ref);
                    let output_witness = target_schema
                        .and_then(|schema| {
                            schema
                                .fields()
                                .iter()
                                .find(|field| field.name() == &aggregate.output_name)
                        })
                        .map(|field| aggregate_visible_type_witness(field.data_type()))
                        .transpose()?;
                    if let Some(witness) = output_witness {
                        let input_scale = match input_type {
                            Some(DataType::Decimal128(_, scale)) => i64::from(*scale),
                            _ => -1,
                        };
                        arguments.push(build::cast(
                            build::integer(input_scale),
                            build::simple_type("BIGINT"),
                        ));
                        arguments.push(witness);
                    }
                    arguments
                } else {
                    let mut arguments = vec![qualified_column(
                        "state",
                        &state_column_name(&aggregate.output_name),
                    )];
                    if let Some(witness) = witness {
                        arguments.push(witness);
                    }
                    arguments
                };
                projection.push(aggregate_projection_item(
                    build::function(
                        build::object_name(vec![build::ident(
                            aggregate_visible_function(aggregate.function),
                            false,
                        )])
                        .map_err(|error| error.to_string())?,
                        arguments,
                    ),
                    &aggregate.output_name,
                ));
            }
        }
    }
    for aggregate in &calls.aggregates {
        let state_names = if aggregate.function == StateCombinator::Avg {
            vec![
                avg_sum_state_column_name(&aggregate.output_name),
                avg_count_state_column_name(&aggregate.output_name),
            ]
        } else {
            vec![state_column_name(&aggregate.output_name)]
        };
        for state_name in state_names {
            projection.push(aggregate_projection_item(
                qualified_column("state", &state_name),
                &state_name,
            ));
        }
    }
    if calls.needs_retraction_count_state() {
        projection.push(aggregate_projection_item(
            qualified_column("state", SQL_MV_AGG_RETRACTION_COUNT_STATE_COLUMN),
            SQL_MV_AGG_RETRACTION_COUNT_STATE_COLUMN,
        ));
    }
    if let Some(branch_id) = branch_id {
        projection.push(aggregate_projection_item(
            build::cast(
                build::integer(i64::from(branch_id)),
                build::simple_type("INT"),
            ),
            BRANCH_ID_COLUMN_NAME,
        ));
    }
    Ok(build::query(ast::SetExpr::Select(ast::AstBox::new(
        build::select(
            projection,
            Some(build::alias(
                build::derived(state_query),
                build::ident("state", false),
                None,
            )),
            None,
            None,
        )
        .map_err(|error| error.to_string())?,
    ))))
}

fn aggregate_projection_item(expr: ast::Expr, alias: &str) -> ast::SelectItem {
    build::item(expr, Some(build::ident(alias, true)))
}

fn aggregate_visible_type_witness(data_type: &DataType) -> Result<ast::Expr, String> {
    let type_name = match data_type {
        DataType::Boolean => build::simple_type("BOOLEAN"),
        DataType::Int8 => build::simple_type("TINYINT"),
        DataType::Int16 => build::simple_type("SMALLINT"),
        DataType::Int32 => build::simple_type("INT"),
        DataType::Int64 => build::simple_type("BIGINT"),
        DataType::Float32 => build::simple_type("FLOAT"),
        DataType::Float64 => build::simple_type("DOUBLE"),
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => build::simple_type("STRING"),
        DataType::Date32 => build::simple_type("DATE"),
        DataType::Timestamp(_, _) => build::simple_type("DATETIME"),
        DataType::Decimal128(precision, scale) if *scale >= 0 => build::type_name(
            build::ident("DECIMAL", false),
            [i64::from(*precision), i64::from(*scale)]
                .into_iter()
                .map(build::numeric_parameter)
                .collect(),
        ),
        other => {
            return Err(format!(
                "unsupported MV aggregate visible target type {other:?}"
            ));
        }
    };
    Ok(build::cast(build::null(), type_name))
}

fn validate_branch_aggregate_contract(
    branch_index: usize,
    calls: &SqlAggregateCalls,
    expected: &SqlAggregateCalls,
) -> Result<(), String> {
    if calls.visible_outputs != expected.visible_outputs {
        return Err(format!(
            "MV first-refresh aggregate branch {branch_index} visible output order differs from branch 0"
        ));
    }
    if calls.group_keys.len() != expected.group_keys.len() {
        return Err(format!(
            "MV first-refresh aggregate branch {branch_index} group-key count differs from branch 0"
        ));
    }
    if calls.aggregates.len() != expected.aggregates.len() {
        return Err(format!(
            "MV first-refresh aggregate branch {branch_index} aggregate count differs from branch 0"
        ));
    }
    for (aggregate_index, (actual, expected)) in calls
        .aggregates
        .iter()
        .zip(expected.aggregates.iter())
        .enumerate()
    {
        if actual.function != expected.function {
            return Err(format!(
                "MV first-refresh aggregate branch {branch_index} aggregate {aggregate_index} function differs from branch 0"
            ));
        }
    }
    Ok(())
}

fn aggregate_visible_function(kind: StateCombinator) -> &'static str {
    match kind {
        StateCombinator::Count => "count_state_visible",
        StateCombinator::Sum => "sum_state_visible",
        StateCombinator::Avg => "avg_state_visible",
        StateCombinator::Min => "min_state_visible",
        StateCombinator::Max => "max_state_visible",
        StateCombinator::BoolOr => "bool_or_state_visible",
        StateCombinator::BoolAnd => "bool_and_state_visible",
        StateCombinator::CountDistinct => "count_distinct_state_visible",
    }
}

fn qualified_column(qualifier: &str, column: &str) -> ast::Expr {
    build::column(build::ident(qualifier, true), build::ident(column, true))
}

#[cfg(test)]
mod tests {
    use arrow::datatypes::{DataType, Field, Schema};
    use std::num::{NonZeroU32, NonZeroU64};
    use std::sync::Arc;

    use super::*;

    type FinalJoinFirstRefreshCompile =
        fn(
            SqlMvJoinFirstRefreshAnalyzed,
            &crate::planning::dml::DmlStatisticsSnapshot,
            crate::compiler::OptimizerWorkerCount,
            crate::compiler::SqlCompileControl,
            &[novarocks_connector_api::connector::StatisticsRequiredAggregation],
            novarocks_connector_types::WriteTargetOrdinal,
            crate::planning::dml::DmlFinalWritePlanContext,
        )
            -> Result<crate::compiler::SqlAuthoredPhysicalPlan, crate::compiler::SqlCompileError>;

    type FinalJoinIncrementalCompile = fn(
        SqlMvJoinIncrementalRefreshAnalyzed,
        &crate::planning::dml::DmlStatisticsSnapshot,
        crate::compiler::OptimizerWorkerCount,
        crate::compiler::SqlCompileControl,
        Vec<crate::planning::dml::DmlChangeStreamStatisticsTarget>,
        crate::planning::dml::DmlWritePlanShape,
        crate::planning::dml::DmlFinalWritePlanContext,
    ) -> Result<
        crate::planning::dml::DmlFinalChangeStreamPlan,
        crate::compiler::SqlCompileError,
    >;

    type FinalMvIncrementalCompile = fn(
        SqlMvIncrementalRefreshAnalyzed,
        &crate::planning::dml::DmlStatisticsSnapshot,
        crate::compiler::OptimizerWorkerCount,
        crate::compiler::SqlCompileControl,
        Vec<crate::planning::dml::DmlChangeStreamStatisticsTarget>,
        crate::planning::dml::DmlWritePlanShape,
        crate::planning::dml::DmlFinalWritePlanContext,
    ) -> Result<
        crate::planning::dml::DmlFinalChangeStreamPlan,
        crate::compiler::SqlCompileError,
    >;

    fn parse_query(sql: &str) -> ast::Query {
        let query = &novarocks_sql_parser::parser::parse_query(sql).expect("parse query");
        query.clone()
    }

    fn sqlx2_target_binding() -> SqlTableBindingId {
        SqlTableBindingId::new(
            crate::binding::SqlTableBindingScopeId::new(NonZeroU64::new(701).unwrap()),
            NonZeroU32::new(1).unwrap(),
        )
    }

    fn sqlx2_target_contract() -> MvFirstRefreshTargetContract {
        MvFirstRefreshTargetContract::try_new(
            Arc::new(Schema::new(vec![Field::new(
                "__apply_key__",
                DataType::Utf8,
                false,
            )])),
            vec![1],
            0,
            "__apply_key__".to_string(),
        )
        .expect("valid SQL target contract")
    }

    struct CanonicalCatalog;

    impl crate::compiler::SqlCatalogSnapshot for CanonicalCatalog {
        fn planner_table_provider(&self) -> &dyn crate::catalog::PlannerTableProvider {
            panic!("plain canonical request construction must not resolve a catalog")
        }
    }

    #[derive(Debug)]
    struct CanonicalFunctions;

    impl crate::compiler::SqlFunctionCatalog for CanonicalFunctions {
        fn snapshot(&self) -> Arc<dyn crate::compiler::SqlFunctionCatalog> {
            Arc::new(Self)
        }

        fn resolve_scalar_signature(
            &self,
            _name: &str,
            _arg_types: &[arrow::datatypes::DataType],
            _control: &dyn novarocks_scalar_types::PureCompileControl,
        ) -> Result<crate::functions::ResolvedScalarFunction, crate::functions::ResolveError>
        {
            panic!("plain canonical request construction must not resolve functions")
        }

        fn contains_aggregate(&self, _name: &str) -> bool {
            panic!("plain canonical request construction must not classify functions")
        }

        fn resolve_aggregate_signature(
            &self,
            _name: &str,
            _arg_types: &[arrow::datatypes::DataType],
            _control: &dyn novarocks_scalar_types::PureCompileControl,
        ) -> Result<novarocks_functions::ResolvedAggregateSignature, crate::functions::ResolveError>
        {
            panic!("plain canonical request construction must not resolve functions")
        }

        fn resolve_aggregate_trusted(
            &self,
            _name: &str,
            _arg_types: &[arrow::datatypes::DataType],
            _control: &dyn novarocks_scalar_types::PureCompileControl,
        ) -> Result<novarocks_functions::ResolvedAggregateSignature, crate::functions::ResolveError>
        {
            panic!("plain canonical request construction must not resolve functions")
        }

        fn volatility(&self, _name: &str) -> crate::functions::FunctionVolatility {
            panic!("plain canonical request construction must not resolve functions")
        }
    }

    #[test]
    fn join_first_refresh_canonical_request_avoids_imv_rewrite_and_terminal_is_sealed() {
        let query = parse_query("SELECT 1");
        let catalog = CanonicalCatalog;
        let functions = CanonicalFunctions;
        let request = plain_join_first_refresh_logical_request(
            query,
            None,
            "db".to_string(),
            crate::compiler::SessionOptimizerSettings::default(),
            crate::compiler::SqlPlanningEnvironment::Distributed,
            &catalog,
            &functions,
            installed![Identity],
            crate::sql_mode::SqlSemanticSettings::default(),
            crate::constant::test_constant_policy(),
            crate::compiler::SqlCompileControl::unbounded(),
        );
        assert!(request.imv_rewrite.is_none());
        let _: fn(
            SqlMvJoinFirstRefreshAnalyzeContext<'_>,
        )
            -> Result<SqlMvJoinFirstRefreshAnalyzed, crate::compiler::SqlCompileError> =
            analyze_join_first_refresh_connector_write;
        let _: FinalJoinFirstRefreshCompile = compile_final_join_first_refresh_connector_write_plan;
    }

    #[test]
    fn join_incremental_terminal_keeps_canonical_request_plain_and_sealed() {
        let query = parse_query("SELECT 1");
        let catalog = CanonicalCatalog;
        let functions = CanonicalFunctions;
        let request = plain_join_first_refresh_logical_request(
            query,
            None,
            "db".to_string(),
            crate::compiler::SessionOptimizerSettings::default(),
            crate::compiler::SqlPlanningEnvironment::Distributed,
            &catalog,
            &functions,
            installed![Identity],
            crate::sql_mode::SqlSemanticSettings::default(),
            crate::constant::test_constant_policy(),
            crate::compiler::SqlCompileControl::unbounded(),
        );
        assert!(request.imv_rewrite.is_none());
        let _: fn(
            SqlMvJoinIncrementalRefreshAnalyzeContext<'_>,
        )
            -> Result<SqlMvJoinIncrementalRefreshAnalyzed, crate::compiler::SqlCompileError> =
            analyze_join_incremental_refresh_change_stream;
        let _: FinalJoinIncrementalCompile = compile_final_join_incremental_refresh_change_stream;
    }

    #[test]
    fn canonical_incremental_terminal_enables_only_sealed_imv_rewrite() {
        let query = parse_query("SELECT 1");
        let input = crate::compiler::SqlImvPlanningInput::new(
            crate::compiler::mv_rewrite::test_incremental_snapshot_handle(),
            crate::compiler::SqlImvRewriteValidation::None,
        );
        let catalog = CanonicalCatalog;
        let functions = CanonicalFunctions;
        let request = canonical_incremental_change_stream_request(
            query,
            &input,
            None,
            "db".to_string(),
            crate::compiler::SqlPlanningEnvironment::Distributed,
            &catalog,
            &functions,
            installed![Identity],
            crate::constant::test_constant_policy(),
            crate::compiler::SqlCompileControl::unbounded(),
        );
        assert!(request.imv_rewrite.is_some());
        assert_eq!(
            request
                .session
                .optimizer_settings
                .enable_global_runtime_filter,
            Some(false)
        );
        let _: fn(
            SqlMvIncrementalRefreshAnalyzeContext<'_>,
        )
            -> Result<SqlMvIncrementalRefreshAnalyzed, crate::compiler::SqlCompileError> =
            analyze_mv_incremental_refresh_change_stream;
        let _: FinalMvIncrementalCompile = compile_final_mv_incremental_refresh_change_stream;
    }

    #[test]
    fn incremental_analysis_consumes_captured_canonical_occurrence_identity() {
        let installation = installation![Identity];

        use crate::compiler::{
            CatalogRelationFact, SqlCapturedCatalogPreparation, SqlCompileControl,
        };
        use crate::planner::table::{
            ScanSource, SqlScanKind, SqlScanSource, SqlTableIdentity, TableDef,
        };
        use crate::planning::dml::{
            DmlChangeStreamRoute, DmlWritePlanInput, DmlWriteTarget, DmlWriteTargetField,
        };
        use novarocks_connector_api::connector::ConnectorMutationRouteInput;
        use novarocks_connector_api::connector::write_stack::{
            ConnectorWriteColocation, ConnectorWriteLayoutPreference,
            ConnectorWriteRouteRequirements,
        };
        use novarocks_connector_types::ConnectorWriteFieldToken;
        use novarocks_connector_types::WriteTargetOrdinal;
        use novarocks_connector_types::{ConnectorRowMutationEffect, ConnectorWriteRouteId};
        let column = novarocks_catalog_types::schema::ColumnDef {
            name: "k".into(),
            data_type: DataType::Int64,
            nullable: false,
            write_default: None,
            logical_type: None,
        };
        // Both qualified and definition-context lookup must preserve ice.db.b.
        // This executes the production incremental analyzer and its unchanged
        // ordered-occurrence validator, not only a request constructor.
        for (sql, current_catalog) in [
            ("SELECT k FROM ice.db.b", None),
            ("SELECT k FROM b", Some("ice")),
        ] {
            let query = parse_query(sql);
            let capture = SqlCapturedCatalogPreparation::try_new(
                query.clone(),
                current_catalog,
                "db",
                SqlCompileControl::unbounded(),
            )
            .unwrap();
            let [need] = capture.needs() else {
                panic!("one canonical base")
            };
            assert_eq!(need.relation().fqn(), "ice.db.b");
            let table = TableDef {
                name: "b".into(),
                columns: vec![column.clone()],
                iceberg_row_lineage_metadata_columns: Vec::new(),
                source: ScanSource::Sql(SqlScanSource::new(
                    SqlTableBindingId::new_for_test(1),
                    SqlTableIdentity::try_new("ice".into(), "db".into(), "b".into()).unwrap(),
                    SqlScanKind::FrozenInputSet {
                        version: crate::planner::table::SqlTableVersionSelector::Snapshot(22),
                    },
                )),
            };
            let fact = CatalogRelationFact::resolved(
                need,
                crate::catalog::ResolvedAnalyzerTable::from_planner(Some("ice"), "db", table),
            )
            .unwrap();
            let catalog = capture.capture(&[fact]).unwrap();
            let token = ConnectorWriteFieldToken::from_bytes([1; 32]);
            let route = DmlChangeStreamRoute {
                route_id: ConnectorWriteRouteId::from_bytes([2; 32]),
                write_target_ordinal: WriteTargetOrdinal::try_new(0).unwrap(),
                accepted_effects: vec![ConnectorRowMutationEffect::Insert],
                input_ordinals: vec![ConnectorMutationRouteInput::new(token, 0)],
                requirements: ConnectorWriteRouteRequirements {
                    colocation: ConnectorWriteColocation::None,
                    layout: ConnectorWriteLayoutPreference::None,
                },
                sink: DmlWritePlanInput::try_new(
                    crate::planning::dml::DmlWriteSinkMode::Data,
                    DmlWriteTarget {
                        binding: sqlx2_target_binding(),
                        catalog: "ice".into(),
                        namespace: "db".into(),
                        table: "mv".into(),
                        fields: vec![DmlWriteTargetField {
                            storage_type: None,
                            token,
                            column: column.clone(),
                            is_hidden: false,
                        }],
                    },
                    vec![column.clone()],
                    crate::planning::dml::ConnectorWriteInputBinding::RootOutputByOrdinal,
                )
                .unwrap(),
            };
            let result = analyze_mv_incremental_refresh_change_stream(
                SqlMvIncrementalRefreshAnalyzeContext {
                    canonical_query: Box::new(query),
                    imv_rewrite: crate::compiler::SqlImvPlanningInput::new(
                        crate::compiler::mv_rewrite::test_incremental_snapshot_handle(),
                        crate::compiler::SqlImvRewriteValidation::None,
                    ),
                    write_mode: SqlMvIncrementalWriteMode::FastAppend,
                    routes: vec![route],
                    current_catalog: current_catalog.map(str::to_owned),
                    current_database: "db".into(),
                    environment: crate::compiler::SqlPlanningEnvironment::Distributed,
                    catalog: &catalog,
                    functions: (installation.metadata()
                        as &dyn crate::compiler::SqlFunctionCatalog),

                    sealed_functions: installation.clone(),
                    constant_policy: crate::constant::test_constant_policy(),
                    control: SqlCompileControl::unbounded(),
                },
            );
            let analyzed = result.unwrap_or_else(|error| {
                panic!("canonical incremental analysis failed for {sql}: {error}")
            });
            let statistics = crate::planning::dml::DmlStatisticsSnapshot::from_evidence([
                crate::planning::dml::DmlStatisticsEvidence::Missing {
                    binding: SqlTableBindingId::new_for_test(1),
                    label: "ice.db.b".into(),
                    reason: "test fixture has no published statistics".into(),
                },
            ]);
            let optimized =
                crate::compiler::SqlCompiler::optimize(crate::compiler::SqlOptimizeRequest::new(
                    analyzed.analyzed,
                    &statistics,
                    crate::compiler::OptimizerWorkerCount::UNKNOWN,
                    SqlCompileControl::unbounded(),
                ))
                .unwrap()
                .into_optimized_output()
                .unwrap();
            let producer = add_join_incremental_change_stream_effect(
                optimized.optimized_tree,
                &optimized.change_stream,
                analyzed.write_mode,
                novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
                optimized.function_catalog.as_ref(),
                crate::optimizer::test_optimizer_control(),
            )
            .unwrap();
            assert_eq!(
                incremental_events(&producer),
                vec![ConnectorRowMutationEffect::Insert]
            );
            let physical = crate::planner::optimizer_bridge::to_physical_plan(
                &producer,
                crate::optimizer::test_optimizer_control(),
            )
            .unwrap();
            fn check(plan: &crate::planner::physical::PhysicalPlanNode, sources: &mut usize) {
                use crate::planner::physical::PhysicalPlanKind;
                if let PhysicalPlanKind::Scan(scan) = &plan.kind {
                    let ScanSource::Sql(source) = &scan.table.source;
                    assert!(!matches!(
                        source.kind,
                        SqlScanKind::MvContentTarget { .. } | SqlScanKind::MvTargetState { .. }
                    ));
                    if matches!(source.kind, SqlScanKind::Delta { .. }) {
                        *sources += 1;
                    }
                }
                assert!(!matches!(
                    plan.kind,
                    PhysicalPlanKind::HashJoin(_) | PhysicalPlanKind::NestLoopJoin(_)
                ));
                for child in &plan.children {
                    check(child, sources);
                }
            }
            let mut sources = 0;
            check(&physical, &mut sources);
            assert_eq!(
                sources, 1,
                "actual canonical append analysis retains the one typed Delta source"
            );
        }
    }

    #[test]
    fn canonical_incremental_terminal_aliases_aggregate_group_keys_inside_sql() {
        let mut query = parse_query("SELECT k, sum(v) FROM b GROUP BY k");
        let snapshot = crate::compiler::mv_rewrite::test_aggregate_snapshot(Vec::new(), None, None);
        alias_incremental_aggregate_group_key_projection(&mut query, &snapshot)
            .expect("sealed aggregate snapshot aliases the canonical query");
        let ast::SetExpr::Select(select) = query.body.as_ref() else {
            panic!("fixture must retain SELECT body");
        };
        let ast::SelectItem::SingleColumn(projection_column) = &select.projection[0] else {
            panic!("group key must have SQL-owned alias");
        };
        let ast::SingleColumn {
            alias: Some(alias), ..
        } = projection_column.as_ref()
        else {
            panic!("group key must have SQL-owned alias");
        };
        assert_eq!(alias.value, "k");
    }

    fn incremental_column(id: u32, name: &str) -> crate::analysis::OutputColumn {
        crate::analysis::OutputColumn {
            column_id: crate::column_id::ColumnId(id),
            name: name.to_string(),
            value_type: novarocks_scalar_types::FunctionValueType::new(
                arrow::datatypes::DataType::Int64,
                true,
            ),

            is_internal: false,
        }
    }

    fn incremental_producer(
        columns: Vec<crate::analysis::OutputColumn>,
    ) -> crate::optimizer::OptimizedOperatorNode {
        let mut node = crate::optimizer::OptimizedOperatorNode {
            op: crate::optimizer::operator::Operator::PhysicalValues(
                crate::optimizer::operator::ValuesOp {
                    rows: vec![],
                    columns: columns.clone(),
                },
            ),
            children: vec![],
            output_columns: columns,
            stats: Default::default(),
            explain_stats: Default::default(),
            execution_props: Default::default(),
        };
        crate::optimizer::optimized_tree::attach_scalar_arena(
            &mut node,
            std::sync::Arc::new(crate::optimizer::scalar::ScalarArena::new()),
        );
        node
    }

    fn incremental_events(
        producer: &crate::optimizer::OptimizedOperatorNode,
    ) -> Vec<novarocks_connector_types::ConnectorRowMutationEffect> {
        let crate::optimizer::operator::Operator::PhysicalChangeEventExpand(expand) = &producer.op
        else {
            panic!("the change-stream producer root must be the ChangeEventExpand");
        };
        expand.events.iter().map(|event| event.effect).collect()
    }

    #[test]
    fn an_append_only_incremental_refresh_expands_one_insert_event() {
        let producer = add_join_incremental_change_stream_effect(
            incremental_producer(vec![incremental_column(1, "k")]),
            &crate::planner::imv_rewrite::change_stream::ImvChangeStreamDescriptor::default(),
            SqlMvIncrementalWriteMode::FastAppend,
            novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
            sql_catalog![Identity],
            crate::optimizer::test_optimizer_control(),
        )
        .expect("an append-only producer expands");

        assert_eq!(
            incremental_events(&producer),
            vec![novarocks_connector_types::ConnectorRowMutationEffect::Insert]
        );
        let crate::optimizer::operator::Operator::PhysicalChangeEventExpand(expand) = &producer.op
        else {
            unreachable!("asserted above");
        };
        assert_eq!(
            expand.events[0].predicate, None,
            "with nothing to distinguish, every row is the one event"
        );
        assert_eq!(
            producer.output_columns.last().expect("effect output").name,
            crate::common::change_stream::ROW_MUTATION_EFFECT_COLUMN,
        );
        assert_eq!(
            expand.effect_column_id,
            producer
                .output_columns
                .last()
                .expect("effect output")
                .column_id
        );
    }

    #[test]
    fn a_row_delta_refresh_separates_delete_fresh_and_replace() {
        let producer = add_join_incremental_change_stream_effect(
            incremental_producer(vec![
                incremental_column(1, "k"),
                incremental_column(2, crate::common::CHANGE_OP_COLUMN),
                incremental_column(3, "_file"),
            ]),
            &crate::planner::imv_rewrite::change_stream::ImvChangeStreamDescriptor::default(),
            SqlMvIncrementalWriteMode::RowDelta,
            novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
            sql_catalog![Text, Value],
            crate::optimizer::test_optimizer_control(),
        )
        .expect("a row-delta producer expands");

        assert_eq!(
            incremental_events(&producer),
            vec![
                novarocks_connector_types::ConnectorRowMutationEffect::Delete,
                novarocks_connector_types::ConnectorRowMutationEffect::Insert,
                novarocks_connector_types::ConnectorRowMutationEffect::Replace,
            ],
            "a deleted row, a row landing where none stands, and a row replacing one"
        );
        let crate::optimizer::operator::Operator::PhysicalChangeEventExpand(expand) = &producer.op
        else {
            unreachable!("asserted above");
        };
        assert!(
            expand.events.iter().all(|event| event.predicate.is_some()),
            "every branch must select itself; the expand emits one row per matching event, so an \
             unconditional branch would duplicate rows rather than lose a race"
        );
    }

    #[test]
    fn content_application_routes_positions_and_leaves_insert_lineage_fresh() {
        use crate::common::{
            CHANGE_OP_COLUMN, ICEBERG_FILE_PATH_COL, ICEBERG_LAST_UPDATED_SEQ_COL,
            ICEBERG_ROW_ID_COL, ICEBERG_ROW_POS_COL,
        };
        use crate::optimizer::operator::{ContentApplyOp, Operator};
        use arrow::datatypes::{DataType, Fields};
        use novarocks_connector_types::ConnectorRowMutationEffect;
        use novarocks_scalar_types::FunctionValueType;

        let mut file = incremental_column(2, ICEBERG_FILE_PATH_COL);
        file.value_type = FunctionValueType::new(DataType::Utf8, true);
        let mut spec = incremental_column(4, "_spec_id");
        spec.value_type = FunctionValueType::new(DataType::Int32, true);
        let mut partition = incremental_column(5, "_partition");
        partition.value_type = FunctionValueType::new(DataType::Struct(Fields::empty()), true);
        let mut action = incremental_column(6, CHANGE_OP_COLUMN);
        action.value_type = FunctionValueType::new(DataType::Int8, false);
        let columns = vec![
            incremental_column(1, "k"),
            file,
            incremental_column(3, ICEBERG_ROW_POS_COL),
            spec,
            partition,
            action,
        ];
        let mut content = incremental_producer(columns.clone());
        content.op = Operator::PhysicalContentApply(ContentApplyOp {
            verify_only: false,
            route_keys: Box::from([0]),
            demand_keys: Box::new([]),
            output_columns: columns,
        });
        let producer = add_join_incremental_change_stream_effect(
            content,
            &crate::planner::imv_rewrite::change_stream::ImvChangeStreamDescriptor::default(),
            SqlMvIncrementalWriteMode::RowDelta,
            novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
            sql_catalog![Text, Value],
            crate::optimizer::test_optimizer_control(),
        )
        .expect("content application binds the managed writer layout");
        assert_eq!(
            producer
                .output_columns
                .iter()
                .map(|column| column.name.as_str())
                .collect::<Vec<_>>(),
            [
                "k",
                ICEBERG_ROW_ID_COL,
                ICEBERG_LAST_UPDATED_SEQ_COL,
                ICEBERG_FILE_PATH_COL,
                ICEBERG_ROW_POS_COL,
                "_spec_id",
                "_partition",
                crate::common::change_stream::ROW_MUTATION_EFFECT_COLUMN,
            ],
        );
        assert_eq!(
            incremental_events(&producer),
            [
                ConnectorRowMutationEffect::Delete,
                ConnectorRowMutationEffect::Insert
            ],
        );
        let Operator::PhysicalChangeEventExpand(expand) = &producer.op else {
            unreachable!("incremental_events verified the expansion");
        };
        for column in &producer.output_columns[1..3] {
            assert_eq!(
                column.value_type,
                FunctionValueType::new(DataType::Int64, true)
            );
            assert!(expand.events.iter().all(|event| {
                event
                    .assignments
                    .iter()
                    .all(|assignment| assignment.output_column_id != column.column_id)
            }));
        }
        for locator in &producer.output_columns[3..7] {
            assert!(expand.events[0].assignments.iter().any(|assignment| {
                assignment.output_column_id == locator.column_id && assignment.expr.is_some()
            }));
        }
    }

    #[test]
    fn join_incremental_terminal_rejects_incomplete_route_facts() {
        let error = validate_join_incremental_routes(&[])
            .expect_err("no admitted route must fail closed before planning");
        assert!(error.contains("at least one admitted writer route"));
    }

    #[test]
    fn aggregate_join_terminal_requires_execution_layout_and_both_pinned_bases() {
        let mut snapshot = (*crate::compiler::mv_rewrite::test_join_snapshot(true)).clone();
        Arc::make_mut(&mut snapshot.schema_contract).join = None;
        validate_join_incremental_snapshot(&snapshot)
            .expect("zero-key aggregate refresh has aggregate execution facts");

        let mut missing_layout = snapshot.clone();
        missing_layout.aggregate_execution = None;
        assert!(
            validate_join_incremental_snapshot(&missing_layout)
                .unwrap_err()
                .contains("no aggregate execution layout")
        );
        snapshot.base_snapshots = Arc::from([snapshot.base_snapshots[0].clone()]);
        assert!(
            validate_join_incremental_snapshot(&snapshot)
                .unwrap_err()
                .contains("fewer than two pinned bases")
        );
    }

    #[test]
    fn row_join_terminal_keeps_equality_reachability_mandatory() {
        let mut snapshot = (*crate::compiler::mv_rewrite::test_join_snapshot(false)).clone();
        validate_join_incremental_snapshot(&snapshot).unwrap();
        Arc::make_mut(&mut snapshot.schema_contract)
            .join
            .as_mut()
            .unwrap()
            .predicates
            .clear();
        assert!(
            validate_join_incremental_snapshot(&snapshot)
                .unwrap_err()
                .contains("no join predicate facts")
        );
        Arc::make_mut(&mut snapshot.schema_contract).join = None;
        assert!(
            validate_join_incremental_snapshot(&snapshot)
                .unwrap_err()
                .contains("no join contract")
        );
    }

    #[test]
    fn sqlx2_mv_first_refresh_plan_is_sql_only_and_binding_scoped() {
        let plan = SqlMvFirstRefreshPlanner::plan(SqlMvFirstRefreshPlannerInput {
            shape: MvFirstRefreshShape::Projection,
            target_contract: sqlx2_target_contract(),
            target_binding: sqlx2_target_binding(),
            root_distribution: RootDistributionRequirement::ShuffleOutputName(
                "__apply_key__".to_string(),
            ),
            artifact: SqlMvFirstRefreshArtifactInput::Sql(MvFirstRefreshPhysicalQuery {
                query: Box::new(parse_query("SELECT 1 AS \"__apply_key__\"")),
                root_hash_column: "__apply_key__".to_string(),
            }),
        })
        .expect("pure SQL first-refresh plan");

        assert_eq!(plan.shape(), MvFirstRefreshShape::Projection);
        assert_eq!(plan.target_binding(), sqlx2_target_binding());
        assert_eq!(plan.target_contract().hidden_hash_key(), "__apply_key__");
        assert!(matches!(
            plan.into_artifact(),
            SqlMvFirstRefreshPlanArtifact::Sql(_)
        ));
    }

    #[test]
    fn sqlx2_mv_first_refresh_plan_rejects_implicit_or_wrong_distribution() {
        let make_input = |root_distribution| SqlMvFirstRefreshPlannerInput {
            shape: MvFirstRefreshShape::Projection,
            target_contract: sqlx2_target_contract(),
            target_binding: sqlx2_target_binding(),
            root_distribution,
            artifact: SqlMvFirstRefreshArtifactInput::Sql(MvFirstRefreshPhysicalQuery {
                query: Box::new(parse_query("SELECT 1 AS \"__apply_key__\"")),
                root_hash_column: "__apply_key__".to_string(),
            }),
        };

        assert!(
            SqlMvFirstRefreshPlanner::plan(make_input(RootDistributionRequirement::Any)).is_err()
        );
        assert!(
            SqlMvFirstRefreshPlanner::plan(make_input(
                RootDistributionRequirement::ShuffleOutputName("other".to_string())
            ))
            .is_err()
        );
    }

    fn projection_expression<'a>(query: &'a ast::Query, output: &str) -> &'a ast::Expr {
        let ast::SetExpr::Select(select) = query.body.as_ref() else {
            panic!("expected SELECT");
        };
        select
            .projection
            .iter()
            .find_map(|item| match item {
                ast::SelectItem::SingleColumn(column)
                    if column
                        .alias
                        .as_ref()
                        .is_some_and(|alias| alias.value == output) =>
                {
                    Some(&column.expression)
                }
                _ => None,
            })
            .expect("expected named projection")
    }

    fn assert_function(query: &ast::Query, expected: &str) {
        use ast::Visit;
        struct Functions(Vec<String>);
        impl ast::Visit for Functions {
            fn visit_function_call(&mut self, call: &ast::FunctionCall) {
                self.0.push(
                    call.name
                        .parts
                        .iter()
                        .map(|part| part.value.as_str())
                        .collect::<Vec<_>>()
                        .join("."),
                );
                ast::walk_function_call(self, call);
            }
        }
        let mut functions = Functions(Vec::new());
        functions.visit_query(query);
        assert!(
            functions.0.iter().any(|name| name == expected),
            "expected {expected}, found {:?}",
            functions.0
        );
    }

    fn snapshot_literals(query: &ast::Query) -> Vec<String> {
        use ast::Visit;
        struct Versions(Vec<String>);
        impl ast::Visit for Versions {
            fn visit_table(&mut self, table: &ast::Table) {
                if let Some(version) = &table.query_period {
                    assert_eq!(version.range_type, ast::QueryPeriodRangeType::Version);
                    let ast::Expr::Literal(ast::Literal {
                        kind:
                            ast::LiteralKind::Long {
                                spelling: value, ..
                            },
                        ..
                    }) = crate::analyzer::iceberg_ref::query_period_end(version).unwrap()
                    else {
                        panic!("expected snapshot integer");
                    };
                    self.0.push(value.clone());
                }
                ast::walk_table(self, table);
            }
        }
        let mut versions = Versions(Vec::new());
        versions.visit_query(query);
        versions.0
    }

    fn pin() -> SqlMvSnapshotPin {
        SqlMvSnapshotPin::from_entries_for_tests(&[(7, "ice.db.fact", 42, "fact-uuid")])
    }

    fn aggregate_calls(sql: &str) -> crate::planning::mv::SqlMvAggregateCalls {
        crate::planning::mv::extract_aggregate_sql_calls(sql_catalog![Aggregate], &parse_query(sql))
            .unwrap()
    }

    fn aggregate_target_contract() -> MvFirstRefreshTargetContract {
        MvFirstRefreshTargetContract::try_new(
            Arc::new(Schema::new(vec![
                Field::new(SQL_MV_ROW_ID_COLUMN, DataType::Utf8, false),
                Field::new("k", DataType::Int64, true),
                Field::new("total", DataType::Int64, true),
                Field::new("__agg_state_total", DataType::Binary, true),
                Field::new(
                    SQL_MV_AGG_RETRACTION_COUNT_STATE_COLUMN,
                    DataType::Binary,
                    true,
                ),
            ])),
            vec![1, 2, 3, 4, 5],
            0,
            SQL_MV_ROW_ID_COLUMN.to_string(),
        )
        .expect("valid aggregate target contract")
    }

    fn projection_target_contract() -> MvFirstRefreshTargetContract {
        MvFirstRefreshTargetContract::try_new(
            Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, true)])),
            vec![1],
            0,
            String::new(),
        )
        .expect("valid projection target contract")
    }

    #[test]
    fn first_refresh_artifact_builder_seals_every_supported_shape() {
        let aggregate_sql = "SELECT k, sum(v) AS total FROM ice.db.fact GROUP BY k";
        let aggregate_shape = aggregate_calls(aggregate_sql);
        let union_sql = "SELECT v FROM ice.db.a UNION ALL SELECT v FROM ice.db.b";
        let union_pin = SqlMvSnapshotPin::from_entries_for_tests(&[
            (7, "ice.db.a", 11, "a-uuid"),
            (42, "ice.db.b", 22, "b-uuid"),
        ]);
        let branch_sql = "SELECT k, sum(v) AS total FROM ice.db.a GROUP BY k UNION ALL SELECT k, sum(v) AS total FROM ice.db.b GROUP BY k";
        let branch_calls = aggregate_calls("SELECT k, sum(v) AS total FROM ice.db.a GROUP BY k");

        let projection = SqlMvFirstRefreshArtifactBuilder::try_new(
            parse_query("SELECT v FROM ice.db.fact"),
            pin(),
            Some("ice".to_string()),
            "db".to_string(),
            projection_target_contract(),
            SqlMvFirstRefreshArtifactShape::Projection,
        )
        .unwrap()
        .build()
        .unwrap();
        assert!(projection.root_hash_column().is_empty());

        let union = SqlMvFirstRefreshArtifactBuilder::try_new(
            parse_query(union_sql),
            union_pin.clone(),
            Some("ice".to_string()),
            "db".to_string(),
            projection_target_contract(),
            SqlMvFirstRefreshArtifactShape::UnionProjection { branch_count: 2 },
        )
        .unwrap()
        .build()
        .unwrap();
        assert!(union.root_hash_column().is_empty());

        let aggregate = SqlMvFirstRefreshArtifactBuilder::try_new(
            parse_query(aggregate_sql),
            pin(),
            Some("ice".to_string()),
            "db".to_string(),
            aggregate_target_contract(),
            SqlMvFirstRefreshArtifactShape::Aggregate {
                calls: aggregate_shape.clone(),
                aggregate_input_types: vec![None],
            },
        )
        .unwrap()
        .build()
        .unwrap();
        assert_eq!(aggregate.root_hash_column(), SQL_MV_ROW_ID_COLUMN);

        let fan_in_sql = "SELECT k, sum(v) AS total FROM (SELECT k, v FROM ice.db.a UNION ALL SELECT k, v FROM ice.db.b) AS input GROUP BY k";
        let fan_in = SqlMvFirstRefreshArtifactBuilder::try_new(
            parse_query(fan_in_sql),
            union_pin.clone(),
            Some("ice".to_string()),
            "db".to_string(),
            aggregate_target_contract(),
            SqlMvFirstRefreshArtifactShape::FanInAggregate {
                calls: aggregate_calls(fan_in_sql),
                aggregate_input_types: vec![None],
            },
        )
        .unwrap()
        .build()
        .unwrap();
        assert_eq!(fan_in.root_hash_column(), SQL_MV_ROW_ID_COLUMN);

        let branch = SqlMvFirstRefreshArtifactBuilder::try_new(
            parse_query(branch_sql),
            union_pin,
            Some("ice".to_string()),
            "db".to_string(),
            aggregate_target_contract(),
            SqlMvFirstRefreshArtifactShape::BranchUnionAggregate {
                branch_count: 2,
                calls: branch_calls,
            },
        )
        .unwrap()
        .build()
        .unwrap();
        assert_eq!(branch.root_hash_column(), SQL_MV_ROW_ID_COLUMN);
    }

    #[test]
    fn first_refresh_artifact_builder_fails_closed_for_malformed_facts() {
        assert!(
            SqlMvFirstRefreshArtifactBuilder::try_new(
                parse_query("SELECT v FROM ice.db.fact"),
                pin(),
                Some("ice".to_string()),
                "db".to_string(),
                projection_target_contract(),
                SqlMvFirstRefreshArtifactShape::UnionProjection { branch_count: 0 },
            )
            .is_err()
        );

        let missing_root_contract = MvFirstRefreshTargetContract::try_new(
            Arc::new(Schema::new(vec![Field::new(
                "value",
                DataType::Int64,
                true,
            )])),
            vec![1],
            0,
            "__missing_apply_key__".to_string(),
        )
        .unwrap();
        assert!(
            SqlMvFirstRefreshArtifactBuilder::try_new(
                parse_query("SELECT v FROM ice.db.fact"),
                pin(),
                Some("ice".to_string()),
                "db".to_string(),
                missing_root_contract,
                SqlMvFirstRefreshArtifactShape::Projection,
            )
            .is_err()
        );

        let mismatched_root_contract = MvFirstRefreshTargetContract::try_new(
            Arc::new(Schema::new(vec![Field::new(
                "other_key",
                DataType::Utf8,
                false,
            )])),
            vec![1],
            0,
            "other_key".to_string(),
        )
        .unwrap();
        assert!(
            SqlMvFirstRefreshArtifactBuilder::try_new(
                parse_query("SELECT v FROM ice.db.fact"),
                pin(),
                Some("ice".to_string()),
                "db".to_string(),
                mismatched_root_contract,
                SqlMvFirstRefreshArtifactShape::Projection,
            )
            .unwrap()
            .build()
            .is_err()
        );
    }

    #[test]
    fn projection_writes_only_visible_columns_at_the_exact_pin() {
        let prepared = prepare_projection_first_refresh_write_sql(
            &parse_query("SELECT v FROM ice.db.fact"),
            &pin(),
            Some("ice"),
            "db",
        )
        .unwrap();
        assert!(prepared.root_hash_column().is_empty());
        use ast::SyntaxEq;
        assert!(prepared.query().syntax_eq(&parse_query(
            "SELECT v FROM ice.db.fact FOR VERSION AS OF 42",
        )));
    }

    #[test]
    fn aggregate_uses_be_visible_and_state_projection() {
        let query = parse_query("SELECT k, sum(v) AS total FROM ice.db.fact GROUP BY k");
        let calls = SqlAggregateCalls::extract(&query).unwrap();
        let prepared =
            prepare_aggregate_first_refresh_write_sql(&query, &calls, &pin(), Some("ice"), "db")
                .unwrap();
        assert_eq!(prepared.root_hash_column(), SQL_MV_ROW_ID_COLUMN);
        assert_function(prepared.query(), "mv_group_row_id");
        assert_function(prepared.query(), "sum_state_visible");
        projection_expression(prepared.query(), "__agg_state_total");
    }

    #[test]
    fn aggregate_first_refresh_keeps_text_and_numeric_visible_type_witnesses() {
        use ast::SyntaxEq;

        let query = parse_query(
            "SELECT k, min(s) AS mn, max(s) AS mx, min(v) AS low FROM ice.db.fact GROUP BY k",
        );
        let calls = SqlAggregateCalls::extract(&query).unwrap();
        let prepare = |text_type| {
            let schema = Schema::new(vec![
                Field::new("k", DataType::Int32, true),
                Field::new("mn", text_type, true),
                Field::new("mx", DataType::Utf8View, true),
                Field::new("low", DataType::Int64, true),
            ]);
            prepare_aggregate_first_refresh_write_sql_with_target_schema_and_input_types(
                &query,
                &calls,
                &pin(),
                Some("ice"),
                "db",
                Some(&schema),
                None,
            )
        };
        let expected = [
            (
                "mn",
                "min_state_visible(\"state\".\"__agg_state_mn\", CAST(NULL AS STRING))",
            ),
            (
                "mx",
                "max_state_visible(\"state\".\"__agg_state_mx\", CAST(NULL AS STRING))",
            ),
            (
                "low",
                "min_state_visible(\"state\".\"__agg_state_low\", CAST(NULL AS BIGINT))",
            ),
        ]
        .map(|(name, sql)| {
            (
                name,
                novarocks_sql_parser::parser::parse_expression(sql).unwrap(),
            )
        });
        for data_type in [DataType::Utf8View, DataType::Utf8, DataType::LargeUtf8] {
            let prepared = prepare(data_type).unwrap();
            assert_eq!(snapshot_literals(prepared.query()), vec!["42"]);
            for (name, expression) in &expected {
                assert!(projection_expression(prepared.query(), name).syntax_eq(expression));
            }
        }
        for data_type in [
            DataType::Binary,
            DataType::LargeBinary,
            DataType::BinaryView,
        ] {
            let error = prepare(data_type.clone())
                .err()
                .expect("binary target is unsupported");
            assert_eq!(
                error,
                format!("unsupported MV aggregate visible target type {data_type:?}")
            );
        }
    }

    #[test]
    fn fan_in_aggregate_remains_one_pinned_be_state_project() {
        let sql = "SELECT k, sum(v) AS total FROM (SELECT k, v FROM ice.db.a UNION ALL SELECT k, v FROM ice.db.b) AS input GROUP BY k";
        let query = parse_query(sql);
        let calls = SqlAggregateCalls::extract(&query).unwrap();
        let pin = SqlMvSnapshotPin::from_entries_for_tests(&[
            (7, "ice.db.a", 11, "a-uuid"),
            (42, "ice.db.b", 22, "b-uuid"),
        ]);
        let prepared = prepare_fan_in_aggregate_first_refresh_write_sql(
            &query,
            &calls,
            &pin,
            Some("ice"),
            "db",
        )
        .unwrap();
        assert_eq!(prepared.root_hash_column(), SQL_MV_ROW_ID_COLUMN);
        assert_eq!(snapshot_literals(prepared.query()), vec!["11", "22"]);
        assert_function(prepared.query(), "sum_state_visible");
    }

    #[test]
    fn fan_in_decimal_avg_freezes_input_scale_and_visible_type_in_be_sql() {
        let sql = "SELECT k, avg(d) AS a_d FROM (SELECT k, d FROM ice.db.a UNION ALL SELECT k, d FROM ice.db.b) AS input GROUP BY k";
        let query = parse_query(sql);
        let calls = SqlAggregateCalls::extract(&query).unwrap();
        let target = Schema::new(vec![
            Field::new("k", DataType::Int32, true),
            Field::new("a_d", DataType::Decimal128(20, 4), true),
        ]);
        let prepared =
            prepare_fan_in_aggregate_first_refresh_write_sql_with_target_schema_and_input_types(
                &query,
                &calls,
                &SqlMvSnapshotPin::from_entries_for_tests(&[
                    (7, "ice.db.a", 11, "a"),
                    (42, "ice.db.b", 22, "b"),
                ]),
                Some("ice"),
                "db",
                Some(&target),
                Some(&[Some(DataType::Decimal128(20, 4))]),
            )
            .unwrap();
        use ast::SyntaxEq;
        let expected = novarocks_sql_parser::parser::parse_expression(
            "avg_state_visible(\"state\".\"__agg_state_a_d_avg_sum\", \"state\".\"__agg_state_a_d_avg_count\", CAST(4 AS BIGINT), CAST(NULL AS DECIMAL(20,4)))",
        ).unwrap();
        assert!(projection_expression(prepared.query(), "a_d").syntax_eq(&expected));
    }

    #[test]
    fn composed_aggregate_remains_one_pinned_be_state_project() {
        let sql = "SELECT a.k, count(*) AS total FROM ice.db.a AS a JOIN ice.db.b AS b ON a.k = b.k GROUP BY a.k";
        let query = parse_query(sql);
        let calls = SqlAggregateCalls::extract(&query).unwrap();
        let pin = SqlMvSnapshotPin::from_entries_for_tests(&[
            (7, "ice.db.a", 11, "a-uuid"),
            (42, "ice.db.b", 22, "b-uuid"),
        ]);
        let prepared = prepare_composed_aggregate_first_refresh_write_sql(
            &query,
            &calls,
            &pin,
            Some("ice"),
            "db",
        )
        .unwrap();
        assert_eq!(prepared.root_hash_column(), SQL_MV_ROW_ID_COLUMN);
        assert_eq!(snapshot_literals(prepared.query()), vec!["11", "22"]);
        assert_function(prepared.query(), "count_state_visible");
    }

    #[test]
    fn branch_union_first_refresh_preserves_four_original_branch_outputs() {
        let queries = (0..4)
            .map(|index| format!("SELECT k, sum(v) AS total FROM ice.db.t{index} GROUP BY k"))
            .collect::<Vec<_>>();
        let select_query = parse_query(&queries.join(" UNION ALL "));
        let calls = SqlAggregateCalls::extract(&parse_query(&queries[0])).unwrap();
        let pin = SqlMvSnapshotPin::from_entries_for_tests(&[
            (1, "ice.db.t0", 10, "t0"),
            (2, "ice.db.t1", 11, "t1"),
            (3, "ice.db.t2", 12, "t2"),
            (4, "ice.db.t3", 13, "t3"),
        ]);
        let prepared = prepare_branch_union_aggregate_first_refresh_write_sql(
            &select_query,
            4,
            &calls,
            &pin,
            Some("ice"),
            "db",
        )
        .unwrap();
        let ast::SetExpr::SetOperation(root) = prepared.query().body.as_ref() else {
            panic!("expected UNION ALL");
        };
        assert_eq!(root.operator, ast::SetOperator::Union);
        assert!(!root.distinct);
        assert!(root.corresponding.is_none());
        assert_eq!(root.inputs.len(), 4);
        for (index, input) in root.inputs.iter().enumerate() {
            let branch = build::query(input.clone());
            assert_eq!(snapshot_literals(&branch), vec![(10 + index).to_string()]);
            let ast::SetExpr::Select(select) = input else {
                panic!("branch SELECT");
            };
            for name in ["k", "total", SQL_MV_ROW_ID_COLUMN, BRANCH_ID_COLUMN_NAME] {
                assert!(
                    select.projection.iter().any(|item| matches!(item,
                        ast::SelectItem::SingleColumn(column)
                            if column.alias.as_ref().is_some_and(|alias| alias.value == name && alias.quoted)
                    )),
                    "branch {index} lost exact output alias {name}"
                );
            }
            let Some(ast::Relation::Aliased(alias)) = &select.from else {
                panic!("derived state source alias");
            };
            let ast::Relation::TableSubquery(node) = alias.relation.as_ref() else {
                panic!("derived state source");
            };
            assert_eq!(alias.alias.value, "state");
            let ast::SetExpr::Select(state) = node.query.body.as_ref() else {
                panic!("state SELECT");
            };
            let Some(ast::Relation::Table(table)) = &state.from else {
                panic!("original table");
            };
            let name = &table.name;
            assert_eq!(
                name.parts
                    .iter()
                    .map(|part| part.value.clone())
                    .collect::<Vec<_>>(),
                vec!["ice".to_string(), "db".to_string(), format!("t{index}")]
            );
        }
        assert_eq!(
            snapshot_literals(prepared.query()),
            vec!["10", "11", "12", "13"]
        );
        fn collect_branch_ids(body: &ast::SetExpr, ids: &mut Vec<String>) {
            match body {
                ast::SetExpr::SetOperation(operation) => {
                    for input in &operation.inputs {
                        collect_branch_ids(input, ids);
                    }
                }
                ast::SetExpr::Select(select) => {
                    let expr = select
                        .projection
                        .iter()
                        .find_map(|item| match item {
                            ast::SelectItem::SingleColumn(column)
                                if column
                                    .alias
                                    .as_ref()
                                    .is_some_and(|alias| alias.value == BRANCH_ID_COLUMN_NAME) =>
                            {
                                Some(&column.expression)
                            }
                            _ => None,
                        })
                        .expect("branch id projection");
                    let ast::Expr::Cast(cast) = expr else {
                        panic!("branch id CAST");
                    };
                    let ast::Expr::Literal(ast::Literal {
                        kind:
                            ast::LiteralKind::Long {
                                spelling: value, ..
                            },
                        ..
                    }) = &cast.expression
                    else {
                        panic!("branch id integer");
                    };
                    ids.push(value.clone());
                }
                _ => panic!("expected branch SELECT"),
            }
        }
        let mut ids = Vec::new();
        collect_branch_ids(&prepared.query().body, &mut ids);
        assert_eq!(ids, vec!["0", "1", "2", "3"]);
    }

    #[test]
    fn aggregate_avg_nondecimal_input_keeps_signed_scale_witness() {
        use ast::SyntaxEq;
        let query = parse_query("SELECT k, avg(v) AS total FROM ice.db.fact GROUP BY k");
        let calls = SqlAggregateCalls::extract(&query).unwrap();
        let schema = Schema::new(vec![Field::new("total", DataType::Float64, true)]);
        let prepared =
            prepare_aggregate_first_refresh_write_sql_with_target_schema_and_input_types(
                &query,
                &calls,
                &pin(),
                Some("ice"),
                "db",
                Some(&schema),
                Some(&[Some(DataType::Float64)]),
            )
            .unwrap();
        let source = "avg_state_visible(\"state\".\"__agg_state_total_avg_sum\", \"state\".\"__agg_state_total_avg_count\", CAST(-1 AS BIGINT), CAST(NULL AS DOUBLE))";
        let expected = novarocks_sql_parser::parser::parse_expression(source).unwrap();
        assert!(projection_expression(prepared.query(), "total").syntax_eq(&expected));
    }

    #[test]
    fn target_contract_rejects_schema_identity_and_partition_drift() {
        let expected = Arc::new(Schema::new(vec![
            Field::new("value", DataType::Int64, true),
            Field::new("__apply_key__", DataType::Utf8, false),
        ]));
        let contract = MvFirstRefreshTargetContract::try_new(
            Arc::clone(&expected),
            vec![1, 2],
            7,
            "__apply_key__".to_string(),
        )
        .expect("valid target contract");
        contract
            .validate_observed(expected.as_ref(), &[1, 2], 7)
            .expect("exact observed contract");
        assert!(
            contract
                .validate_observed(expected.as_ref(), &[1, 3], 7)
                .is_err()
        );
        assert!(
            contract
                .validate_observed(expected.as_ref(), &[1, 2], 8)
                .is_err()
        );
        let drifted_schema = Arc::new(Schema::new(vec![
            Field::new("value", DataType::Int64, false),
            Field::new("__apply_key__", DataType::Utf8, false),
        ]));
        assert!(
            contract
                .validate_observed(drifted_schema.as_ref(), &[1, 2], 7)
                .is_err()
        );
    }
    #[test]
    fn actual_incremental_expansion_preserves_interner_control_categories() {
        use novarocks_scalar_types::{CompileControlError, CompilePhase, PureCompileControl};
        struct Refuse {
            cause: CompileControlError,
            at_entry: bool,
            seen: std::sync::atomic::AtomicBool,
        }
        impl PureCompileControl for Refuse {
            fn checkpoint(&self, _: CompilePhase, units: u32) -> Result<(), CompileControlError> {
                if (self.at_entry && units == 0) || (!self.at_entry && units == 256) {
                    self.seen.store(true, std::sync::atomic::Ordering::SeqCst);
                    return Err(self.cause.clone());
                }
                Ok(())
            }
        }
        for cause in [
            CompileControlError::Cancelled,
            CompileControlError::DeadlineExceeded,
            CompileControlError::ResourceExhausted,
        ] {
            for at_entry in [true, false] {
                let control = Refuse {
                    cause: cause.clone(),
                    at_entry,
                    seen: std::sync::atomic::AtomicBool::new(false),
                };
                let data_type = arrow::datatypes::DataType::Struct(
                    (0..300)
                        .map(|i| {
                            arrow::datatypes::Field::new(
                                format!("f{i}"),
                                arrow::datatypes::DataType::Int64,
                                false,
                            )
                        })
                        .collect(),
                );
                let mut column = incremental_column(1, "payload");
                column.value_type =
                    novarocks_scalar_types::FunctionValueType::new(data_type, false);
                let result = add_join_incremental_change_stream_effect(
                    incremental_producer(vec![column]),
                    &crate::planner::imv_rewrite::change_stream::ImvChangeStreamDescriptor::default(
                    ),
                    SqlMvIncrementalWriteMode::FastAppend,
                    novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
                    sql_catalog![Identity],
                    &control,
                );
                assert!(
                    control.seen.load(std::sync::atomic::Ordering::SeqCst),
                    "the original control must observe the refused work"
                );
                assert!(matches!(
                    (cause.clone(), result),
                    (
                        CompileControlError::Cancelled,
                        Err(crate::compiler::SqlCompileError::Cancelled)
                    ) | (
                        CompileControlError::DeadlineExceeded,
                        Err(crate::compiler::SqlCompileError::DeadlineExceeded)
                    ) | (
                        CompileControlError::ResourceExhausted,
                        Err(crate::compiler::SqlCompileError::ResourceExhausted)
                    )
                ));
            }
        }
    }

    #[test]
    fn join_two_phase_analysis_keeps_root_decimal_policy_in_the_consumed_request() {
        let installation = installation![Value];

        use novarocks_scalar_types::DecimalOverflowPolicy;

        let query = parse_query("WITH SESSION sql_mode = 'ERROR_IF_OVERFLOW' SELECT 1");
        let base = crate::sql_mode::SqlSemanticSettings::default();
        assert_eq!(
            base.sql_mode().decimal_overflow_policy(),
            DecimalOverflowPolicy::OutputNull
        );
        let effective = crate::sql_mode::query_sql_semantics(&base, &query).unwrap();
        let policy = effective.sql_mode().decimal_overflow_policy();
        assert_eq!(policy, DecimalOverflowPolicy::ReportError);
        let tables = crate::planning::catalog::PlannerMemoryCatalog::default();
        let catalog = crate::compiler::SqlPlannerTableSnapshot::new(&tables);
        let functions = installation.metadata() as &dyn crate::compiler::SqlFunctionCatalog;
        let control = crate::compiler::SqlCompileControl::unbounded();
        let constant_policy = crate::constant::test_constant_validation(37);
        let request = plain_join_first_refresh_logical_request(
            query,
            None,
            "db".into(),
            crate::compiler::SessionOptimizerSettings::default(),
            crate::compiler::SqlPlanningEnvironment::Distributed,
            &catalog,
            functions,
            installation.clone(),
            effective.clone(),
            constant_policy,
            control.clone(),
        );
        let logical = crate::compiler::SqlCompiler::analyze(request)
            .unwrap()
            .into_complete()
            .unwrap()
            .into_logical_output()
            .unwrap();
        let logical_request = crate::compiler::SqlAnalyzeRequest::new_logical(
            logical.logical_plan,
            logical.factory,
            logical.root_semantics,
            crate::compiler::SqlCompileIntent::ChangeStreamWrite,
            crate::compiler::SqlSessionContext {
                sql_semantics: effective,
                current_catalog: None,
                current_database: "db".into(),
                optimizer_settings: crate::planning::dml::dml_change_stream_optimizer_settings(),
            },
            crate::compiler::SqlPlanningEnvironment::NotApplicable,
            installation.clone(),
            constant_policy,
            control.clone(),
        )
        .with_function_catalog(functions.snapshot());
        let analyzed = crate::compiler::SqlCompiler::analyze(logical_request)
            .unwrap()
            .into_pending()
            .unwrap();
        assert_eq!(analyzed.decimal_overflow_policy(), policy);
        assert_eq!(analyzed.constant_policy(), constant_policy);
        let statistics = crate::planning::dml::DmlStatisticsSnapshot::empty();
        let optimize = crate::compiler::SqlOptimizeRequest::new(
            analyzed,
            &statistics,
            crate::compiler::OptimizerWorkerCount::UNKNOWN,
            control,
        );
        assert_eq!(optimize.decimal_overflow_policy(), policy);
        assert_eq!(optimize.constant_policy(), constant_policy);
    }
}
