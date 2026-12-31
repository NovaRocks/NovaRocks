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

//! Asynchronous mutation preparation. The supervised action owns each actual
//! computation and keeps the prepared sources, original identity and session.

use super::*;
use crate::execution::mutation::OwnedMutationStatement;
use crate::execution::mutation_match_read::{
    bind_mutation_match_read, load_row_mutation_target, mutation_match_select,
};
use crate::planning::WriteSource;
use crate::write_session::WriteBeginReceiving;
use novarocks_connector_api::connector::{
    ConnectorControlPlanningPin, ConnectorRequestContext, ConnectorRowMutationPreparation,
    ConnectorRowMutationStrategy,
};
use novarocks_connector_types::ConnectorWriteOperationId;
use novarocks_execution_types::query_options::QueryOptions;
use novarocks_sql::column_value_type::ColumnValueType;

type DmlError = crate::dml::error::DmlExecutionError;
type Target = novarocks_catalog::resolver::ResolvedTableTarget;

/// Pure connector-signed preparation of the exact admitted UPDATE or MERGE.
/// Its original signed facts remain stable through asynchronous preparation.
pub enum PreparedMutationFacts {
    Update(
        Box<PreparedUpdateMutation>,
        novarocks_sql::compiler::RelationPolicyFacts,
    ),
    Merge(Box<PreparedMergeMutation>),
}

pub enum PreparedChange {
    Direct(Result<u64, DmlError>),
    Rows(PreparedMutationFacts),
}

pub async fn prepare_mutation_facts_async(
    state: &crate::kernel::DmlExecutionKernel,
    statement: &OwnedMutationStatement,
    source: &str,
    target: &Target,
    target_ref: &str,
    request: &novarocks_query::admitted_query_context::RequestContext,
    planning_pin: ConnectorControlPlanningPin,
    execution: QueryExecutionContext,
    connector_context: &ConnectorRequestContext,
    operation_id: ConnectorWriteOperationId,
) -> Result<PreparedChange, DmlError> {
    let current_catalog = request.session().current_catalog();
    let (binding, policies) = load_authorized_mutation_target(
        state,
        &execution,
        statement,
        target,
        planning_pin,
        connector_context,
        source,
    )
    .await?;
    if let OwnedMutationStatement::Update(stmt) = statement
        && let Some(outcome) = complete_command(
            state,
            request,
            &binding,
            target,
            stmt,
            &policies,
            connector_context,
        )
        .await?
    {
        return Ok(PreparedChange::Direct(outcome));
    }
    // The same pure signers own strategy, base, complete target types and
    // assignment/partition admission. No second preparation or lease is minted.
    match statement {
        OwnedMutationStatement::Update(statement) => finish_update_mutation_preparation(
            statement,
            current_catalog,
            target.clone(),
            target_ref.to_owned(),
            binding,
            &execution,
            connector_context,
            operation_id,
        )
        .map(Box::new)
        .map(|p| PreparedChange::Rows(PreparedMutationFacts::Update(p, policies))),
        OwnedMutationStatement::Merge(statement) => finish_merge_mutation_preparation(
            statement,
            target.clone(),
            target_ref.to_owned(),
            binding,
            &execution,
            connector_context,
            operation_id,
        )
        .map(Box::new)
        .map(|p| PreparedChange::Rows(PreparedMutationFacts::Merge(p))),
    }
}

pub(super) async fn load_authorized_mutation_target(
    state: &crate::kernel::DmlExecutionKernel,
    execution: &QueryExecutionContext,
    statement: &OwnedMutationStatement,
    target: &Target,
    planning_pin: ConnectorControlPlanningPin,
    connector_context: &ConnectorRequestContext,
    source: &str,
) -> Result<
    (
        crate::write_target::ConnectorWriteTargetBinding,
        novarocks_sql::compiler::RelationPolicyFacts,
    ),
    DmlError,
> {
    use novarocks_connector_types::{ConnectorError, ConnectorErrorKind};
    use novarocks_query::session_error::QueryServiceError;
    use novarocks_sql::analyze_error::AnalyzeError;
    let (mutation, span) = match statement {
        OwnedMutationStatement::Update(update) => (
            if update.delete {
                crate::protection::WriteMutation::Delete
            } else {
                crate::protection::WriteMutation::Update
            },
            update.table.span,
        ),
        OwnedMutationStatement::Merge(merge) => {
            (crate::protection::WriteMutation::Merge, merge.table.span)
        }
    };
    let binding = load_row_mutation_target(target, planning_pin, connector_context)
        .await
        .map_err(|error| {
            if let DmlError::Application(service) = &error
                && let Some(cause) = service.failure_cause()
                && cause
                    .downcast_ref::<ConnectorError>()
                    .is_some_and(|cause| cause.kind() == ConnectorErrorKind::NotFound)
            {
                return QueryServiceError::from_user_error_with_cause(
                    AnalyzeError::unknown_table(
                        format!(
                            "Table '{}.{}.{}' does not exist",
                            target.catalog, target.namespace, target.table
                        ),
                        span,
                    )
                    .to_user_error(Some(source)),
                    cause.clone(),
                )
                .into();
            }
            error
        })?;
    state.protection().check_admitted(
        binding.planning_pin(),
        target,
        mutation,
        binding.metadata(),
        connector_context.clone(),
    )?;
    let explicit_branch = match statement {
        OwnedMutationStatement::Update(u) => u.table.branch_is_explicit(),
        OwnedMutationStatement::Merge(m) => m.table.branch_is_explicit(),
    };
    if explicit_branch && binding.derive_write_lease()?.keyed_dml().is_some() {
        return Err("Keyed targets cannot select branches".into());
    }
    use crate::execution::target_policy::{self, Operation};
    let kind = match statement {
        OwnedMutationStatement::Update(u) if u.delete => Operation::Delete,
        OwnedMutationStatement::Update(_) => Operation::Update,
        OwnedMutationStatement::Merge(_) => Operation::Merge,
    };
    let policies =
        target_policy::select(state, target, &binding, execution, connector_context, kind).await?;
    Ok((binding, policies))
}

impl PreparedMutationFacts {
    pub fn target(&self) -> &Target {
        match self {
            Self::Update(p, _) => &p.target,
            Self::Merge(p) => &p.target,
        }
    }
    pub fn target_ref(&self) -> &str {
        match self {
            Self::Update(p, _) => &p.target_ref,
            Self::Merge(p) => &p.target_ref,
        }
    }
    pub fn execution(&self) -> &QueryExecutionContext {
        match self {
            Self::Update(p, _) => &p.execution,
            Self::Merge(p) => &p.execution,
        }
    }
    pub fn context(&self) -> &ConnectorRequestContext {
        match self {
            Self::Update(p, _) => &p.connector_context,
            Self::Merge(p) => &p.connector_context,
        }
    }
    fn strategy(&self) -> ConnectorRowMutationStrategy {
        match self {
            Self::Update(p, _) => p.mode,
            Self::Merge(p) => p.table_write_mode,
        }
    }
    fn columns(&self) -> &[novarocks_catalog_types::schema::ColumnDef] {
        match self {
            Self::Update(p, _) => &p.target_columns,
            Self::Merge(p) => &p.target_columns,
        }
    }
    fn planning_pin(&self) -> &ConnectorControlPlanningPin {
        match self {
            Self::Update(p, _) => &p.planning_pin,
            Self::Merge(p) => &p.planning_pin,
        }
    }
    fn write(&self) -> &novarocks_connector_api::connector::ConnectorWrite {
        match self {
            Self::Update(p, _) => &p.write,
            Self::Merge(p) => &p.write,
        }
    }
    fn signed(&self) -> Result<&ConnectorRowMutationPreparation, String> {
        let preparations = match self {
            Self::Update(p, _) => p.mor_preparations.as_ref(),
            Self::Merge(p) => p.mor_preparations.as_ref(),
        }
        .ok_or_else(|| {
            "mutation preparation lost its original signed connector facts".to_owned()
        })?;
        Ok(&preparations.preparation)
    }

    pub async fn prepare_mor_write_async(
        self: &Arc<Self>,
        state: &DmlExecutionKernel,
        receiving: Arc<WriteBeginReceiving>,
    ) -> Result<PreparedMorMutationWrite, DmlError> {
        if !matches!(
            self.strategy(),
            Strategy::MergeOnRead | Strategy::PrimaryKey
        ) {
            return Err("MOR preparation requires the signed merge-on-read strategy".into());
        }
        let catalog_properties = self.write().catalog_properties().cloned().ok_or_else(|| {
            "connector write lease has no immutable catalog runtime identity".to_owned()
        })?;
        let session = ConnectorWriteSession::begin_async_in(
            crate::write_target::derive_write_stack_lease(
                state.connector_control_host(),
                self.planning_pin(),
            )?,
            catalog_properties,
            crate::execution::iceberg_writer::connector_write_begin_request_on_base(
                self.target(),
                self.target_ref(),
                novarocks_connector_api::connector::ConnectorWriteIntent::RowDelta,
                if self.strategy()==Strategy::PrimaryKey{
                    keyed_input(self.signed()?.match_contract())?
                }else{mor_change_stream_input_request(self.columns(), self.signed()?.match_contract())?},
                novarocks_connector_api::connector::ConnectorWriteAdmissionPurpose::OrdinaryDml,
                Some(self.signed()?.base_version().clone()),
                novarocks_connector_api::connector::write_stack::ConnectorWriteSessionFlavor::RowMutation {
                    admission: self.signed()?.admission(),
                },
                self.context().clone(),
            )?,
            receiving.as_ref(),
        )
        .await
        .map_err(|error| format!("begin connector write session: {error}"))?;
        // Same receiving owns the accepted session before query shaping can fail.
        let facts = Arc::clone(self);
        let cpu = crate::execution::planning_cpu::WritePlanningCpu::new(state, self.execution())?;
        let (mut query, kind, assertion) = cpu
            .run("mutation_source", move |_| {
                Ok::<_, DmlError>(match facts.as_ref() {
                    Self::Update(p, _) => build_update_mor_producer(
                        &p.target,
                        &p.stmt,
                        p.current_catalog.as_deref(),
                        &p.target_columns,
                        &p.target_ref,
                        MutationIdentity::from_preparation(facts.signed()?)?,
                    )?,
                    Self::Merge(p) => build_merge_mor_producer(
                        &p.target,
                        &p.stmt,
                        &p.target_columns,
                        &p.target_ref,
                        MutationIdentity::from_preparation(facts.signed()?)?,
                    )?,
                })
            })
            .await?;
        let from = mutation_match_select(&mut query)?;
        let (target_factor, preparations, explicit_branch) = match self.as_ref() {
            Self::Update(p, _) => {
                let target = match from {
                    novarocks_sql_parser::ast::Relation::Join(join) => join.left.as_mut(),
                    relation => relation,
                };
                (
                    target,
                    p.mor_preparations.as_ref(),
                    p.stmt.table.branch_is_explicit(),
                )
            }
            Self::Merge(p) => {
                let novarocks_sql_parser::ast::Relation::Join(join) = from else {
                    return Err("generated MERGE lost its match target join".into());
                };
                (
                    join.right.as_mut(),
                    p.mor_preparations.as_ref(),
                    p.stmt.table.branch_is_explicit(),
                )
            }
        };
        let preparations = preparations.ok_or("MOR lost its original match preparation")?;
        let original = preparations
            .match_observation
            .as_ref()
            .ok_or("MOR lost its original match observation")?;
        let match_read = bind_mutation_match_read(
            self.target(),
            target_factor,
            true,
            &preparations.preparation,
            original,
            self.planning_pin(),
        )?
        .with_mutation_target(
            &self.target().table,
            explicit_branch.then(|| self.target_ref().to_owned()),
        );
        let match_read = match self.as_ref() {
            Self::Update(p, policies) if p.stmt.delete => {
                match_read.with_target_policies(policies.clone())
            }
            _ => match_read,
        };
        let bindings = Arc::new(WriteBindings::try_new()?);
        novarocks_catalog::query_bindings::register_row_mutation_current(
            &bindings,
            original,
            self.planning_pin(),
            &preparations.preparation,
        )?;
        Ok(PreparedMorMutationWrite {
            state: state.clone(),
            facts: Arc::clone(self),
            session,
            query: Arc::new(query),
            kind,
            assertion,
            bindings,
            match_read,
        })
    }
}

pub struct PreparedMorMutationWrite {
    state: DmlExecutionKernel,
    facts: Arc<PreparedMutationFacts>,
    session: Arc<ConnectorWriteSession>,
    query: Arc<novarocks_sql_parser::ast::Query>,
    kind: DmlChangeStreamKind,
    assertion: Option<DmlPreExpandKeyedAssert>,
    bindings: Arc<WriteBindings>,
    match_read: novarocks_catalog::query_materializer::QueryLocalTableOverlay,
}
impl PreparedMorMutationWrite {
    pub async fn compile_async(
        &self,
        namespace: &novarocks_query::request_session::RequestSessionContext,
        connector: &WriteSource,
        options: Option<QueryOptions>,
    ) -> Result<crate::compiler::PreparedDmlWriteAssembly, DmlError> {
        let (routes, statistics_targets) = bind_change_stream_routes(
            self.facts.target(),
            &self.session,
            self.facts.planning_pin(),
            self.bindings.as_ref(),
        )?;
        let assembly = compile_routed_mutation_write(
            RoutedMutationWrite {
                state: &self.state,
                namespace,
                execution: self.facts.execution(),
                context: self.facts.context(),
                bindings: &self.bindings,
                match_read: &self.match_read,
                session: &self.session,
                query: Arc::clone(&self.query),
                kind: self.kind.clone(),
                assertion: self.assertion.clone(),
                routes,
                statistics_targets,
            },
            connector,
            options,
        )
        .await?;
        if self.facts.strategy() == Strategy::PrimaryKey {
            self.session
                .prepare_writers(self.facts.context())
                .await
                .map_err(|e| e.to_string())?;
        }
        Ok(assembly)
    }
}

pub struct RoutedMutationWrite<'a> {
    pub state: &'a DmlExecutionKernel,
    pub namespace: &'a novarocks_query::request_session::RequestSessionContext,
    pub execution: &'a QueryExecutionContext,
    pub context: &'a novarocks_connector_api::connector::ConnectorRequestContext,
    pub bindings: &'a Arc<WriteBindings>,
    pub match_read: &'a novarocks_catalog::query_materializer::QueryLocalTableOverlay,
    pub session: &'a Arc<ConnectorWriteSession>,
    pub query: Arc<novarocks_sql_parser::ast::Query>,
    pub kind: DmlChangeStreamKind,
    pub assertion: Option<DmlPreExpandKeyedAssert>,
    pub routes: Vec<novarocks_sql::planning::dml::DmlChangeStreamRoute>,
    pub statistics_targets: Vec<novarocks_sql::planning::dml::DmlChangeStreamStatisticsTarget>,
}

/// Mutation change streams fix every optimizer setting except the ones that the
/// statement owns.
pub(super) fn change_stream_settings(
    statement: &novarocks_sql::compiler::SessionOptimizerSettings,
) -> novarocks_sql::compiler::SessionOptimizerSettings {
    novarocks_sql::compiler::SessionOptimizerSettings {
        cost_estimation_worker_count: statement.cost_estimation_worker_count,
        distributed_sort: statement.distributed_sort,
        skip_redundant_sort: statement.skip_redundant_sort,
        optimize_top_n_ranking: statement.optimize_top_n_ranking,
        rewrite_filtering_semi_join_to_inner_join: statement
            .rewrite_filtering_semi_join_to_inner_join,
        join_distribution_type: statement.join_distribution_type,
        join_max_broadcast_table_size_bytes: statement.join_max_broadcast_table_size_bytes,
        ..dml_change_stream_optimizer_settings()
    }
}

pub async fn compile_routed_mutation_write(
    write: RoutedMutationWrite<'_>,
    connector: &WriteSource,
    options: Option<QueryOptions>,
) -> Result<crate::compiler::PreparedDmlWriteAssembly, DmlError> {
    let RoutedMutationWrite {
        state,
        namespace,
        execution,
        context,
        bindings,
        match_read,
        session,
        query,
        kind,
        assertion,
        routes,
        statistics_targets,
    } = write;
    install_dml_fact_source(
        execution,
        namespace,
        context,
        bindings,
        std::slice::from_ref(match_read),
        connector,
    )?;
    let cpu = crate::execution::planning_cpu::WritePlanningCpu::new(state, execution)?;
    let (bound, (kind, routes, _)) = cpu
        .bind(
            state,
            execution,
            bindings,
            connector,
            crate::execution::planning_cpu::WriteSourceCompilation {
                session: novarocks_sql::compiler::SqlSessionContext {
                    sql_semantics: execution.sql_semantics().clone(),
                    current_catalog: namespace.current_catalog().map(str::to_owned),
                    current_database: namespace.current_database().to_owned(),
                    optimizer_settings: change_stream_settings(execution.optimizer_settings()),
                },
                intent: novarocks_sql::compiler::SqlCompileIntent::ChangeStreamWrite,
                root_use: novarocks_sql::compiler::SqlQueryRootUse::Result,
            },
            true,
            move |control| {
                let assignments = mutation_write_assignments(&query, &kind, &routes, control)?;
                Ok(((*query).clone(), (kind, routes, assignments)))
            },
            |(_, _, assignments), _| Ok(assignments.clone()),
        )
        .await?;
    cpu.publish_references(&bound);
    let workers = novarocks_query::preparation::planning::wait_for_workers(execution)
        .await
        .map_err(DmlError::from)?;
    let planning = async {
        use novarocks_query::preparation::statistics::QueryStatisticsContext;
        use novarocks_sql::compiler::SqlOptimizeRequest;
        let analyzed = cpu.run("logical", move |_| bound.plan()).await?;
        let statistics = QueryStatisticsContext::from_statistics_resolver_with_bindings_async(
            state.unified_statistics(),
            Arc::clone(bindings),
            context,
        )
        .await?;
        bindings
            .row_mutation_match_binding()?
            .ok_or("row mutation lost its original target binding")?;
        let pipeline_dop =
            novarocks_query::preparation::contract::completed_plan_dop_domain(options.as_ref())?;
        let (completion, needs) = cpu
            .run("optimize", move |control| {
                let optimize_request =
                    SqlOptimizeRequest::new(analyzed, &statistics, workers, control);
                let policy = optimize_request.decimal_overflow_policy();
                novarocks_sql::planning::dml::begin_final_dml_change_stream(
                    DmlChangeStreamCompileRequest {
                        optimize_request,
                        kind,
                        routes,
                        statistics_targets,
                        pre_expand_keyed_assert: assertion,
                        shape: novarocks_sql::planning::dml::DmlWritePlanShape::Dataflow,
                    },
                    policy,
                    pipeline_dop,
                )
            })
            .await?;
        let sink = novarocks_query::preparation::ReadAccessSink::new();
        let facts = connector.resolve_connector_reads(&needs, &sink).await?;
        connector
            .close()
            .await
            .map_err(|error| format!("{}: {}", error.detail(), error.cause()))?;
        let access = sink
            .try_into_access()
            .map_err(|(error, _)| error.to_string())?;
        let options = Some(
            options.unwrap_or_else(novarocks_query::preparation::contract::synthetic_query_options),
        );
        let session = Arc::clone(session);
        let capacity =
            novarocks_query::preparation::physical_encoding::encoding_capacity(execution)?.clone();
        let kernel = state.clone();
        let assembly = cpu
            .encode(connector, move |control| {
                finish_change_stream_write(
                    &kernel, completion, facts, access, &session, options, &control, &capacity,
                )
            })
            .await?;
        assembly.show_plan(state, context).await;
        Ok(assembly)
    };
    execution
        .cancellation()
        .within_planning_limit(planning, DmlError::from_compile)
        .await
}

fn install_dml_fact_source(
    execution: &QueryExecutionContext,
    namespace: &novarocks_query::request_session::RequestSessionContext,
    context: &novarocks_connector_api::connector::ConnectorRequestContext,
    bindings: &Arc<WriteBindings>,
    overlays: &[novarocks_catalog::query_materializer::QueryLocalTableOverlay],
    connector: &WriteSource,
) -> Result<(), String> {
    let capacity = execution.result_capacity().cloned().ok_or_else(|| {
        "async mutation compilation requires its admitted result capacity".to_owned()
    })?;
    let scope = crate::planning::WriteScope::binding_only(
        execution.view_owners(),
        Arc::clone(bindings),
        context.clone(),
        namespace.current_catalog(),
        capacity.scope(),
        capacity.clone(),
    )
    .map_err(|error| error.to_string())?
    .with_query_local_overlays(overlays.to_vec())
    .with_system_table_source_policy(crate::planning::SystemTableSourcePolicy::Mutation);
    connector.install(
        scope.with_snapshot_planning_owned(
            novarocks_query::preparation::planning::sql_compile_control_from_execution(execution),
            execution.cancellation().clone(),
        ),
        novarocks_query::preparation::request::connector_session(context)?,
        Arc::clone(execution.session_property_inputs()),
    )
}

enum MutationWriteTypeError {
    Source(novarocks_sql::column_value_type::ColumnValueTypeError),
    Control(novarocks_scalar_types::CompileControlError),
}
impl From<novarocks_sql::column_value_type::ColumnValueTypeError> for MutationWriteTypeError {
    fn from(error: novarocks_sql::column_value_type::ColumnValueTypeError) -> Self {
        Self::Source(error)
    }
}
impl From<novarocks_scalar_types::ValueTypeError> for MutationWriteTypeError {
    fn from(error: novarocks_scalar_types::ValueTypeError) -> Self {
        Self::Source(error.into())
    }
}
impl MutationWriteTypeError {
    fn into_compile(self) -> novarocks_sql::compiler::SqlCompileError {
        use novarocks_scalar_types::ValueTypeError;
        use novarocks_sql::compiler::SqlCompileError;
        match self {
            Self::Control(error) => error.into(),
            Self::Source(novarocks_sql::column_value_type::ColumnValueTypeError::Type(
                ValueTypeError::TooDeep | ValueTypeError::TooManyNodes,
            )) => SqlCompileError::ResourceExhausted,
            Self::Source(error) => SqlCompileError::Compilation(error.to_string()),
        }
    }
}

/// Bind generated match-query occurrences to the original routed declarations.
fn mutation_write_assignments(
    query: &ast::Query,
    kind: &DmlChangeStreamKind,
    routes: &[DmlChangeStreamRoute],
    control: &novarocks_sql::compiler::SqlCompileControl,
) -> Result<
    Option<Arc<novarocks_sql::compiler::SqlWriteAssignments>>,
    novarocks_sql::compiler::SqlCompileError,
> {
    use novarocks_scalar_types::PureCompileControl;
    use novarocks_sql::compiler::SqlCompileError;
    let invalid = |detail: &str| SqlCompileError::InvalidRequest(detail.into());
    let declaration = |ordinal: usize| -> Result<_, SqlCompileError> {
        let mut declared = None;
        for route in routes {
            control.checkpoint(novarocks_scalar_types::CompilePhase::Validate, 1)?;
            for (source, (_, input, storage)) in route
                .input_ordinals
                .iter()
                .zip(route.sink.write_field_declarations())
            {
                if source.input_ordinal() as usize != ordinal {
                    continue;
                }
                let input = input
                    .declared_value_type_observed::<MutationWriteTypeError>(|| {
                        control
                            .checkpoint(novarocks_scalar_types::CompilePhase::Validate, 1)
                            .map_err(MutationWriteTypeError::Control)
                    })
                    .map_err(MutationWriteTypeError::into_compile)?;
                let next = (input, storage.cloned());
                if declared.as_ref().is_some_and(|previous| previous != &next) {
                    return Err(invalid(
                        "mutation target has ambiguous routed write declarations",
                    ));
                }
                declared = Some(next);
            }
        }
        declared.ok_or_else(|| {
            invalid("mutation target is absent from its original routed write declarations")
        })
    };
    bind_mutation_write_assignments(query, kind, control, false, declaration)
}

pub fn describe_mutation_write_assignments(
    query: &ast::Query,
    kind: &DmlChangeStreamKind,
    signed: &novarocks_connector_api::connector::ConnectorMutationMatchContract,
    control: &novarocks_sql::compiler::SqlCompileControl,
) -> Result<
    Option<Arc<novarocks_sql::compiler::SqlWriteAssignments>>,
    novarocks_sql::compiler::SqlCompileError,
> {
    use novarocks_scalar_types::{CompilePhase, PureCompileControl};
    use novarocks_sql::compiler::SqlCompileError;
    bind_mutation_write_assignments(query, kind, control, true, |ordinal| {
        control.checkpoint(CompilePhase::Validate, 1)?;
        let field = signed.after_fields().get(ordinal).ok_or_else(|| {
            SqlCompileError::InvalidRequest(
                "Mutation assignment has no signed target declaration".into(),
            )
        })?;
        let input = field.execution_type().ok_or_else(|| {
            SqlCompileError::InvalidRequest("Mutation target field has no signed write type".into())
        })?;
        Ok((input.clone(), field.storage_type().cloned()))
    })
}

pub(super) fn bind_mutation_write_assignments(
    query: &ast::Query,
    kind: &DmlChangeStreamKind,
    control: &novarocks_sql::compiler::SqlCompileControl,
    describe: bool,
    mut declaration: impl FnMut(
        usize,
    ) -> Result<
        (
            novarocks_scalar_types::FunctionValueType,
            Option<novarocks_scalar_types::FunctionValueType>,
        ),
        novarocks_sql::compiler::SqlCompileError,
    >,
) -> Result<
    Option<Arc<novarocks_sql::compiler::SqlWriteAssignments>>,
    novarocks_sql::compiler::SqlCompileError,
> {
    use novarocks_sql::compiler::{SqlCompileError, SqlWriteAssignmentSite, SqlWriteAssignments};
    let (layout, clauses) = match kind {
        DmlChangeStreamKind::Delete { .. } => return Ok(None),
        DmlChangeStreamKind::Keyed {
            layout, clauses, ..
        } => (layout, layout.action.map(|_| clauses)),
        DmlChangeStreamKind::Update { layout, .. } => (layout, None),
        DmlChangeStreamKind::Merge {
            layout, clauses, ..
        } => (layout, Some(clauses)),
    };
    let data =
        clauses.is_none_or(|clauses| clauses.iter().any(|c| c.effect != MergeEffect::Delete));
    if !data && clauses.is_some_and(|clauses| clauses.len() == 1) {
        return Ok(None);
    }
    let invalid = |detail: &str| SqlCompileError::InvalidRequest(detail.into());
    let ast::SetExpr::Select(select) = query.body.as_ref() else {
        return Err(invalid("generated mutation lost its exact SELECT source"));
    };
    let mut sites = Vec::new();
    for (target, column) in layout.columns.iter().enumerate() {
        if !describe && data {
            let (input, storage) = declaration(target)?;
            sites.push(SqlWriteAssignmentSite::try_new(
                column.before,
                input,
                storage,
                control,
            )?);
        }
    }
    let mut bind = |target: usize, ordinal: usize| -> Result<(), SqlCompileError> {
        let Some(ast::SelectItem::SingleColumn(item)) = select.projection.get(ordinal) else {
            return Err(invalid("mutation assignment lost its exact projection"));
        };
        let (input, storage) = declaration(target)?;
        sites.push(
            SqlWriteAssignmentSite::try_new(ordinal, input, storage, control)?
                .with_source_span(item.expression.span()),
        );
        Ok(())
    };
    if let Some(clauses) = clauses {
        for clause in clauses {
            for &(target, ordinal) in &clause.values {
                bind(target, ordinal)?;
            }
        }
    } else {
        for (target, column) in layout.columns.iter().enumerate() {
            if let Some(ordinal) = column.update {
                bind(target, ordinal)?;
            }
        }
    }
    sites.sort_unstable_by_key(SqlWriteAssignmentSite::output_ordinal);
    let assignments =
        SqlWriteAssignments::try_new(sites.into_boxed_slice(), control)?.for_update_target();
    let assignments = if let Some(clauses) = clauses {
        assignments.for_merge(
            layout.clone(),
            clauses.clone(),
            matches!(kind, DmlChangeStreamKind::Merge { .. }),
        )
    } else {
        assignments
    };
    let assignments = if describe {
        assignments.for_mutation_description()
    } else {
        assignments
    };
    Ok(Some(Arc::new(assignments)))
}

#[cfg(test)]
#[path = "mutation_async/typed_assignment_tests.rs"]
mod typed_assignment_tests;

fn literal(
    expr: &ast::Expr,
) -> Option<novarocks_connector_api::connector::keyed_dml::CommandValue> {
    use ast::LiteralKind as L;
    use novarocks_connector_api::connector::keyed_dml::CommandValue as V;
    let (expr, negative) = match expr {
        ast::Expr::Unary(u) if u.operator == ast::UnaryOperator::Minus => {
            (u.expression.as_ref(), true)
        }
        _ => (expr, false),
    };
    let ast::Expr::Literal(l) = expr else {
        return None;
    };
    Some(match &l.kind {
        L::Long {
            parsed_value: n, ..
        } => V::Integer(if negative { n.checked_neg()? } else { *n }),
        L::Decimal(s)
            if s.split_once('.').is_some_and(|(whole, fraction)| {
                !whole.is_empty()
                    && !fraction.is_empty()
                    && whole
                        .bytes()
                        .chain(fraction.bytes())
                        .all(|v| v.is_ascii_digit())
            }) =>
        {
            V::Decimal(if negative { format!("-{s}") } else { s.clone() })
        }
        L::String(s) if !negative => V::Text(s.clone()),
        L::Binary(v) if !negative => V::Binary(v.clone()),
        L::Boolean(b) if !negative => V::Boolean(*b),
        L::Null if !negative => V::Null,
        _ => return None,
    })
}

async fn complete_command(
    state: &DmlExecutionKernel,
    request: &novarocks_query::admitted_query_context::RequestContext,
    binding: &crate::write_target::ConnectorWriteTargetBinding,
    target: &Target,
    stmt: &PreparedUpdateStatement,
    policies: &novarocks_sql::compiler::RelationPolicyFacts,
    context: &ConnectorRequestContext,
) -> Result<Option<Result<u64, DmlError>>, DmlError> {
    use novarocks_connector_api::connector::keyed_dml::*;
    use novarocks_sql::compiler::DeleteAbsorption;
    let lease = binding.derive_write_lease()?;
    let Some(api) = lease.keyed_dml() else {
        return Ok(None);
    };
    if !policies.filters.is_empty() || stmt.source.is_some() || stmt.alias.is_some() {
        return Ok(None);
    }
    let columns = binding.dml_target_columns()?;
    let ordinals =
        validate_update_assignments(&stmt.assignments, &columns).map_err(DmlError::Analyze)?;
    let Some(values) = ordinals
        .iter()
        .zip(&stmt.assignments)
        .map(|(&n, a)| {
            let expr = match &a.value {
                ast::Expr::Parameter(param) => request
                    .execution()
                    .prepared_parameters()?
                    .argument_at(param.span)?,
                value => value,
            };
            Some((columns[n].name.clone(), literal(expr)?))
        })
        .collect::<Option<Vec<_>>>()
    else {
        return Ok(None);
    };
    let mut filter = CommandFilter(Vec::new());
    if let Some(predicate) = &stmt.selection {
        let facts = state.source();
        let result = crate::execution::delete::absorption::command_predicate(
            state,
            target,
            binding,
            predicate,
            policies.clone(),
            request,
            context,
            facts.as_ref(),
        )
        .await;
        facts
            .close()
            .await
            .map_err(|_| "Mutation predicate preparation did not close".to_string())?;
        match result?.0 {
            DeleteAbsorption::Empty => return Ok(Some(Ok(0))),
            DeleteAbsorption::RowLevel => return Ok(None),
            DeleteAbsorption::AllRows => {}
            DeleteAbsorption::Filter(need) => {
                if need
                    .predicates()
                    .iter()
                    .any(|p| !p.extraction_exact() || !p.exact_eligible())
                {
                    return Ok(None);
                }
                let domains = need
                    .filter()
                    .summary()
                    .domains()
                    .ok_or("Missing exact command filter")?;
                for (index, domain) in domains {
                    let column = need
                        .columns()
                        .get(*index as usize)
                        .ok_or("Missing exact command column")?;
                    filter.0.push((column.name().to_owned(), domain.clone()));
                }
            }
        }
    }
    let command = if stmt.delete {
        TableCommand::Delete(filter)
    } else {
        TableCommand::Update(values, filter)
    };
    Ok(
        match api.command(binding.metadata(), command, context).await {
            Ok(CommandChoice::RowLevel) => None,
            Ok(CommandChoice::Counted(n)) => Some(Ok(n)),
            Ok(CommandChoice::NoCount) => Some(Err("Mutation command requires a count".into())),
            Err(e) => Some(Err(
                novarocks_query::session_error::QueryServiceError::from_failure_cause(
                    novarocks_failure_types::SharedFailureCause::new(e),
                )
                .into(),
            )),
        },
    )
}

fn keyed_input(
    contract: &novarocks_connector_api::connector::ConnectorMutationMatchContract,
) -> Result<novarocks_connector_api::connector::ConnectorWriteInputRequest, String> {
    use arrow::datatypes::Field;
    use novarocks_connector_types::ConnectorWriteFieldRequest;
    use novarocks_scalar_types::FunctionValueType;
    let field = |name: &str, value: FunctionValueType| {
        ConnectorWriteFieldRequest::try_new_typed(
            Field::new(name, value.data_type().clone(), value.nullable()),
            value,
        )
        .map_err(|e| e.to_string())
    };
    let mut fields = Vec::new();
    for column in contract.after_fields() {
        fields.push(field(
            column.field().name(),
            column
                .execution_type()
                .ok_or("Missing change column type")?
                .clone(),
        )?);
    }
    for key in contract.identity_fields() {
        let value = key
            .execution_type()
            .ok_or("Missing locator type")?
            .with_nullable(true)
            .map_err(|e| e.to_string())?;
        fields.push(field(key.field().name(), value)?);
    }
    let mut name = "__nr_clause".to_string();
    while fields
        .iter()
        .any(|f| f.field().name().eq_ignore_ascii_case(&name))
    {
        name.push('_')
    }
    fields.push(field(&name, FunctionValueType::new(DataType::Int64, true))?);
    Ok(novarocks_connector_api::connector::ConnectorWriteInputRequest::Data { fields })
}
