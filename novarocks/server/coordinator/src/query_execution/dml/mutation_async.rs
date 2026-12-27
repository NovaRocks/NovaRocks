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
use crate::query_execution::completion_facts::CoordinatorCompletionCustody;
use crate::query_execution::dml::mutation::OwnedMutationStatement;
use crate::query_execution::dml::mutation_match_read::{
    bind_mutation_match_read, load_row_mutation_target, mutation_match_select,
};
use crate::query_execution::write_session::WriteBeginReceiving;
use novarocks_connector_api::connector::{
    ConnectorControlPlanningPin, ConnectorRequestContext, ConnectorRowMutationPreparation,
    ConnectorRowMutationStrategy,
};
use novarocks_connector_types::ConnectorWriteOperationId;
use novarocks_rpc_codec::lifecycle::QueryOptions;
use novarocks_sql::column_value_type::ColumnValueType;

type DmlError = crate::dml::error::DmlExecutionError;
type Target = crate::catalog_application::resolver::ResolvedTableTarget;

/// Pure connector-signed preparation of the exact admitted UPDATE or MERGE.
/// Its original signed facts remain stable through asynchronous preparation.
pub(crate) enum PreparedMutationFacts {
    Update(Box<PreparedUpdateMutation>),
    Merge(Box<PreparedMergeMutation>),
}

pub(crate) async fn prepare_mutation_facts_async(
    state: &crate::query_execution::kernels::DmlExecutionKernel,
    statement: &OwnedMutationStatement,
    target: &Target,
    target_ref: &str,
    current_catalog: Option<&str>,
    planning_pin: ConnectorControlPlanningPin,
    execution: QueryExecutionContext,
    connector_context: &ConnectorRequestContext,
    operation_id: ConnectorWriteOperationId,
) -> Result<PreparedMutationFacts, crate::dml::error::DmlExecutionError> {
    let binding = load_authorized_mutation_target(
        state,
        &execution,
        statement,
        target,
        planning_pin,
        connector_context,
    )
    .await?;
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
        .map(PreparedMutationFacts::Update),
        OwnedMutationStatement::Merge(statement) => finish_merge_mutation_preparation(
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
        .map(PreparedMutationFacts::Merge),
    }
}

pub(super) async fn load_authorized_mutation_target(
    state: &crate::query_execution::kernels::DmlExecutionKernel,
    execution: &QueryExecutionContext,
    statement: &OwnedMutationStatement,
    target: &Target,
    planning_pin: ConnectorControlPlanningPin,
    connector_context: &ConnectorRequestContext,
) -> Result<crate::connector::write_target::ConnectorWriteTargetBinding, DmlError> {
    let mutation = match statement {
        OwnedMutationStatement::Update(_) => {
            crate::mv::domain::iceberg_guard::IcebergMvUserMutation::Update
        }
        OwnedMutationStatement::Merge(_) => {
            crate::mv::domain::iceberg_guard::IcebergMvUserMutation::Merge
        }
    };
    let binding = load_row_mutation_target(target, planning_pin, connector_context).await?;
    crate::mv::domain::iceberg_guard::reject_from_admitted_iceberg_table(
        binding.planning_pin(),
        target,
        mutation,
        binding.metadata(),
        connector_context.clone(),
    )?;
    use crate::query_execution::dml::target_policy::{self, Operation};
    let kind = match statement {
        OwnedMutationStatement::Update(_) => Operation::Update,
        OwnedMutationStatement::Merge(_) => Operation::Merge,
    };
    target_policy::select(state, target, &binding, execution, connector_context, kind).await?;
    Ok(binding)
}

impl PreparedMutationFacts {
    pub(crate) fn target(&self) -> &Target {
        match self {
            Self::Update(p) => &p.target,
            Self::Merge(p) => &p.target,
        }
    }
    pub(crate) fn target_ref(&self) -> &str {
        match self {
            Self::Update(p) => &p.target_ref,
            Self::Merge(p) => &p.target_ref,
        }
    }
    pub(crate) fn execution(&self) -> &QueryExecutionContext {
        match self {
            Self::Update(p) => &p.execution,
            Self::Merge(p) => &p.execution,
        }
    }
    pub(crate) fn context(&self) -> &ConnectorRequestContext {
        match self {
            Self::Update(p) => &p.connector_context,
            Self::Merge(p) => &p.connector_context,
        }
    }
    fn strategy(&self) -> ConnectorRowMutationStrategy {
        match self {
            Self::Update(p) => p.mode,
            Self::Merge(p) => p.table_write_mode,
        }
    }
    fn columns(&self) -> &[novarocks_catalog_types::schema::ColumnDef] {
        match self {
            Self::Update(p) => &p.target_columns,
            Self::Merge(p) => &p.target_columns,
        }
    }
    fn planning_pin(&self) -> &ConnectorControlPlanningPin {
        match self {
            Self::Update(p) => &p.planning_pin,
            Self::Merge(p) => &p.planning_pin,
        }
    }
    fn write(&self) -> &novarocks_connector_api::connector::ConnectorWrite {
        match self {
            Self::Update(p) => &p.write,
            Self::Merge(p) => &p.write,
        }
    }
    fn signed(&self) -> Result<&ConnectorRowMutationPreparation, String> {
        let preparations = match self {
            Self::Update(p) => p.mor_preparations.as_ref(),
            Self::Merge(p) => p.mor_preparations.as_ref(),
        }
        .ok_or_else(|| {
            "mutation preparation lost its original signed connector facts".to_owned()
        })?;
        Ok(&preparations.preparation)
    }

    pub(crate) async fn prepare_mor_write_async(
        self: &Arc<Self>,
        state: &DmlExecutionKernel,
        receiving: Arc<WriteBeginReceiving>,
    ) -> Result<PreparedMorMutationWrite, DmlError> {
        if self.strategy() != ConnectorRowMutationStrategy::MergeOnRead {
            return Err("MOR preparation requires the signed merge-on-read strategy".into());
        }
        let catalog_properties = self.write().catalog_properties().cloned().ok_or_else(|| {
            "connector write lease has no immutable catalog runtime identity".to_owned()
        })?;
        let session = ConnectorWriteSession::begin_async_in(
            crate::connector::write_target::derive_write_stack_lease(
                state.connector_control_host(),
                self.planning_pin(),
            )?,
            catalog_properties,
            crate::query_execution::dml::iceberg_writer::connector_write_begin_request_on_base(
                self.target(),
                self.target_ref(),
                novarocks_connector_api::connector::ConnectorWriteIntent::RowDelta,
                mor_change_stream_input_request(self.columns(), self.signed()?.match_contract())?,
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
        let cpu = crate::query_execution::dml::planning_cpu::WritePlanningCpu::new(
            state,
            self.execution(),
        )?;
        let (mut query, kind, assertion) = cpu
            .run("mutation_source", move |_| {
                Ok::<_, DmlError>(match facts.as_ref() {
                    Self::Update(p) => build_update_mor_producer(
                        &p.target,
                        &p.stmt,
                        p.current_catalog.as_deref(),
                        &p.target_columns,
                        &p.target_ref,
                    )?,
                    Self::Merge(p) => build_merge_mor_producer(
                        &p.target,
                        &p.stmt,
                        p.current_catalog.as_deref(),
                        &p.target_columns,
                        p.insert_columns_resolved.as_deref(),
                        &p.target_ref,
                    )?,
                })
            })
            .await?;
        let from = mutation_match_select(&mut query)?;
        let (target_factor, preparations, explicit_branch) = match self.as_ref() {
            Self::Update(p) => {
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
        let bindings = Arc::new(QueryTableBindingStore::try_new()?);
        bindings.register_row_mutation_current(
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

pub(crate) struct PreparedMorMutationWrite {
    state: DmlExecutionKernel,
    facts: Arc<PreparedMutationFacts>,
    session: Arc<ConnectorWriteSession>,
    query: Arc<novarocks_sql_parser::ast::Query>,
    kind: DmlChangeStreamKind,
    assertion: Option<DmlPreExpandKeyedAssert>,
    bindings: Arc<QueryTableBindingStore>,
    match_read: crate::catalog_application::query_materializer::QueryLocalTableOverlay,
}
impl PreparedMorMutationWrite {
    pub(crate) async fn compile_async(
        &self,
        connector: &CoordinatorCompletionCustody,
        options: Option<QueryOptions>,
    ) -> Result<crate::query_execution::compiler::PreparedDmlWriteAssembly, DmlError> {
        let (routes, statistics_targets) = bind_change_stream_routes(
            self.facts.target(),
            &self.session,
            self.facts.planning_pin(),
            self.bindings.as_ref(),
        )?;
        compile_routed_mutation_write(
            RoutedMutationWrite {
                state: &self.state,
                target: self.facts.target(),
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
        .await
    }
}

pub(crate) struct RoutedMutationWrite<'a> {
    pub state: &'a DmlExecutionKernel,
    pub target: &'a crate::catalog_application::resolver::ResolvedTableTarget,
    pub execution: &'a QueryExecutionContext,
    pub context: &'a novarocks_connector_api::connector::ConnectorRequestContext,
    pub bindings: &'a Arc<QueryTableBindingStore>,
    pub match_read: &'a crate::catalog_application::query_materializer::QueryLocalTableOverlay,
    pub session: &'a Arc<ConnectorWriteSession>,
    pub query: Arc<novarocks_sql_parser::ast::Query>,
    pub kind: DmlChangeStreamKind,
    pub assertion: Option<DmlPreExpandKeyedAssert>,
    pub routes: Vec<novarocks_sql::planning::dml::DmlChangeStreamRoute>,
    pub statistics_targets: Vec<novarocks_sql::planning::dml::DmlChangeStreamStatisticsTarget>,
}

pub(crate) async fn compile_routed_mutation_write(
    write: RoutedMutationWrite<'_>,
    connector: &CoordinatorCompletionCustody,
    options: Option<QueryOptions>,
) -> Result<crate::query_execution::compiler::PreparedDmlWriteAssembly, DmlError> {
    let RoutedMutationWrite {
        state,
        target,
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
        state,
        execution,
        target,
        context,
        bindings,
        std::slice::from_ref(match_read),
        connector,
    )?;
    let cpu = crate::query_execution::dml::planning_cpu::WritePlanningCpu::new(state, execution)?;
    // Mutation change streams fix every other optimizer setting.
    let optimizer_settings = novarocks_sql::compiler::SessionOptimizerSettings {
        cost_estimation_worker_count: execution.optimizer_settings().cost_estimation_worker_count,
        ..dml_change_stream_optimizer_settings()
    };
    let (bound, (kind, routes, _)) = cpu
        .bind(
            state,
            execution,
            bindings,
            connector,
            novarocks_sql::compiler::SqlSessionContext {
                sql_semantics: execution.sql_semantics().clone(),
                current_catalog: Some(target.catalog.clone()),
                current_database: target.namespace.clone(),
                optimizer_settings,
            },
            novarocks_sql::compiler::SqlCompileIntent::ChangeStreamWrite,
            true,
            move |control| {
                let assignments = mutation_write_assignments(&query, &kind, &routes, control)?;
                Ok(((*query).clone(), (kind, routes, assignments)))
            },
            |(_, _, assignments), _| Ok(assignments.clone()),
        )
        .await?;
    let workers = crate::query_execution::planning::wait_for_workers(execution)
        .await
        .map_err(DmlError::from)?;
    let planning = async {
        use crate::query_execution::planning::statistics::QueryStatisticsContext;
        use novarocks_sql::compiler::SqlOptimizeRequest;
        let analyzed = cpu.run("logical", move |_| bound.plan()).await?;
        let statistics = QueryStatisticsContext::from_statistics_resolver_with_bindings_async(
            state,
            Arc::clone(bindings),
            context,
        )
        .await?;
        bindings
            .row_mutation_match_binding()?
            .ok_or("row mutation lost its original target binding")?;
        let pipeline_dop =
            crate::query_execution::contract::completed_plan_dop_domain(options.as_ref())?;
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
        let options =
            Some(options.unwrap_or_else(crate::query_execution::contract::synthetic_query_options));
        let state = state.clone();
        let session = Arc::clone(session);
        let capacity =
            crate::query_execution::physical_encoding::encoding_capacity(execution)?.clone();
        cpu.encode(connector, move |control| {
            finish_change_stream_write(
                &state, completion, facts, access, &session, options, &control, &capacity,
            )
        })
        .await
    };
    execution
        .cancellation()
        .within_planning_limit(planning, DmlError::from_compile)
        .await
}

fn install_dml_fact_source(
    state: &DmlExecutionKernel,
    execution: &QueryExecutionContext,
    target: &crate::catalog_application::resolver::ResolvedTableTarget,
    context: &novarocks_connector_api::connector::ConnectorRequestContext,
    bindings: &Arc<QueryTableBindingStore>,
    overlays: &[crate::catalog_application::query_materializer::QueryLocalTableOverlay],
    connector: &CoordinatorCompletionCustody,
) -> Result<(), String> {
    let capacity = execution.result_capacity().cloned().ok_or_else(|| {
        "async mutation compilation requires its admitted result capacity".to_owned()
    })?;
    let scope = crate::query_execution::completion_facts::StatementFactScope::binding_only(
        execution.view_owners(),
        Arc::clone(bindings),
        context.clone(),
        Some(&target.catalog),
        capacity.scope(),
        capacity.clone(),
    )
    .map_err(|error| error.to_string())?
    .with_query_local_overlays(overlays.to_vec())
    .with_system_table_source_policy(
        crate::query_execution::completion_facts::SystemTableSourcePolicy::Mutation,
    );
    crate::query_execution::completion_facts::install_coordinator_fact_source(
        connector,
        state.completion_fact_owners()?,
        scope.with_snapshot_planning_owned(
            crate::query_execution::planning::sql_compile_control_from_execution(execution),
            execution.cancellation().clone(),
        ),
        crate::query_execution::compiler::connector_session(context)?,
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
/// The ordinal formulas belong to the UPDATE/MERGE query constructors above;
/// names only identify which already-resolved target column an alias denotes.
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
    let declaration =
        |column: &novarocks_catalog_types::schema::ColumnDef| -> Result<_, SqlCompileError> {
            let mut declared = None;
            for route in routes {
                control.checkpoint(novarocks_scalar_types::CompilePhase::Validate, 1)?;
                for (name, input, storage) in route.sink.write_field_declarations() {
                    if name != column.name {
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

pub(crate) fn describe_mutation_write_assignments(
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
    bind_mutation_write_assignments(query, kind, control, true, |column| {
        for field in signed.after_fields() {
            control.checkpoint(CompilePhase::Validate, 1)?;
            if field.field().name() == &column.name {
                let input = field.execution_type().ok_or_else(|| {
                    SqlCompileError::InvalidRequest(
                        "Mutation target field has no signed write type".into(),
                    )
                })?;
                return Ok((input.clone(), field.storage_type().cloned()));
            }
        }
        Err(SqlCompileError::InvalidRequest(
            "Mutation assignment has no signed target declaration".into(),
        ))
    })
}

fn bind_mutation_write_assignments(
    query: &ast::Query,
    kind: &DmlChangeStreamKind,
    control: &novarocks_sql::compiler::SqlCompileControl,
    describe: bool,
    mut declaration: impl FnMut(
        &novarocks_catalog_types::schema::ColumnDef,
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
    use novarocks_scalar_types::PureCompileControl;
    use novarocks_sql::compiler::{SqlCompileError, SqlWriteAssignmentSite, SqlWriteAssignments};
    let (columns, old_start, wildcard) = match kind {
        DmlChangeStreamKind::Delete { .. } => return Ok(None),
        DmlChangeStreamKind::Update { target_columns, .. } => (target_columns, 6, true),
        DmlChangeStreamKind::Merge {
            matched_update: false,
            not_matched_insert: false,
            ..
        } => return Ok(None),
        DmlChangeStreamKind::Merge { target_columns, .. } => (target_columns, 7, false),
    };
    let invalid = |detail: &str| SqlCompileError::InvalidRequest(detail.into());
    let ast::SetExpr::Select(select) = query.body.as_ref() else {
        return Err(invalid("generated mutation lost its exact SELECT source"));
    };
    let mut sites = Vec::new();
    if !describe {
        for (ordinal, column) in columns.iter().enumerate() {
            let (input, storage) = declaration(column)?;
            sites.push(SqlWriteAssignmentSite::try_new(
                old_start + ordinal,
                input,
                storage,
                control,
            )?);
        }
    }
    let first_assignment = if wildcard {
        7
    } else {
        old_start + columns.len()
    };
    if wildcard {
        let valid = if let Some(ast::SelectItem::AllColumns(columns)) = select.projection.get(6) {
            if columns.aliases.is_empty() {
                if let Some(target) = &columns.target {
                    ast::identifier_chain_observed(target, |_| {
                        control.checkpoint(novarocks_scalar_types::CompilePhase::Validate, 1)
                    })?
                    .is_some()
                } else {
                    false
                }
            } else {
                false
            }
        } else {
            false
        };
        if !valid {
            return Err(invalid(
                "generated UPDATE lost its target wildcard occurrence",
            ));
        }
    }
    for (index, item) in select.projection.iter().enumerate().skip(first_assignment) {
        let ast::SelectItem::SingleColumn(single_column) = item else {
            return Err(invalid("mutation assignment lost its exact output alias"));
        };
        let Some(alias) = &single_column.alias else {
            return Err(invalid("mutation assignment lost its exact output alias"));
        };
        let expr = &single_column.expression;

        let name = alias
            .value
            .strip_prefix("__nr_new_")
            .or_else(|| alias.value.strip_prefix("__nr_ins_"))
            .ok_or_else(|| invalid("mutation assignment has an unknown generated output kind"))?;
        let column = columns
            .iter()
            .find(|column| column.name == name)
            .ok_or_else(|| {
                invalid("mutation assignment alias differs from its resolved target column")
            })?;
        let ordinal = if wildcard {
            6 + columns.len() + index - first_assignment
        } else {
            index
        };
        let (input, storage) = declaration(column)?;
        sites.push(
            SqlWriteAssignmentSite::try_new(ordinal, input, storage, control)?
                .with_source_span(expr.span()),
        );
    }
    let assignments = SqlWriteAssignments::try_new(sites.into_boxed_slice(), control)?;
    let assignments = if describe {
        assignments.for_mutation_description()
    } else {
        assignments
    };
    Ok(Some(Arc::new(assignments)))
}

#[cfg(test)]
mod typed_assignment_tests {
    use super::*;
    use arrow::datatypes::DataType;
    use novarocks_scalar_types::FunctionValueType;
    fn route(width: i32) -> DmlChangeStreamRoute {
        use novarocks_connector_api::connector::write_stack::{
            ConnectorWriteColocation, ConnectorWriteLayoutPreference,
            ConnectorWriteRouteRequirements,
        };
        use novarocks_connector_types::WriteTargetOrdinal;
        use novarocks_sql::planning::dml::{
            ConnectorWriteInputBinding, DmlWritePlanInput, DmlWriteSinkMode, DmlWriteTarget,
            DmlWriteTargetField,
        };
        let column = novarocks_catalog_types::schema::ColumnDef::from_value_type(
            "v".into(),
            FunctionValueType::new(DataType::Binary, false),
            None,
        )
        .unwrap();
        let binding = novarocks_sql::binding::SqlTableBindingAllocator::new_unique()
            .unwrap()
            .allocate()
            .unwrap();
        let target = DmlWriteTarget {
            binding,
            catalog: "ice".into(),
            namespace: "db".into(),
            table: "t".into(),
            fields: vec![DmlWriteTargetField {
                token: novarocks_connector_types::ConnectorWriteFieldToken::from_bytes([1; 32]),
                column: column.clone(),
                storage_type: Some(FunctionValueType::new(
                    DataType::FixedSizeBinary(width),
                    false,
                )),
                is_hidden: false,
            }],
        };
        let sink = DmlWritePlanInput::try_new(
            DmlWriteSinkMode::Data,
            target,
            vec![column],
            ConnectorWriteInputBinding::RootOutputByOrdinal,
        )
        .unwrap();
        DmlChangeStreamRoute {
            route_id: novarocks_connector_types::ConnectorWriteRouteId::from_bytes([1; 32]),
            write_target_ordinal: WriteTargetOrdinal::try_new(1).unwrap(),
            accepted_effects: vec![novarocks_connector_types::ConnectorRowMutationEffect::Replace],
            input_ordinals: Vec::new(),
            requirements: ConnectorWriteRouteRequirements {
                colocation: ConnectorWriteColocation::None,
                layout: ConnectorWriteLayoutPreference::None,
            },
            sink,
        }
    }
    fn query(sql: &str) -> ast::Query {
        let query = novarocks_sql_parser::parser::parse_query(sql).unwrap();
        query.clone()
    }
    fn source_columns() -> Vec<novarocks_catalog_types::schema::ColumnDef> {
        vec![
            novarocks_catalog_types::schema::ColumnDef::from_value_type(
                "v".into(),
                FunctionValueType::new(DataType::FixedSizeBinary(4), false),
                None,
            )
            .unwrap(),
        ]
    }
    #[test]
    fn update_generated_occurrences_retain_original_storage_and_user_span() {
        let query = query("SELECT 1, 2, 3, 4, 5, 6, t.*, NULL AS __nr_new_v FROM t");
        let assignments = mutation_write_assignments(
            &query,
            &DmlChangeStreamKind::Update {
                file_metadata: Some([4, 5]),
                target_columns: source_columns(),
            },
            &[route(4)],
            &novarocks_sql::compiler::SqlCompileControl::unbounded(),
        )
        .unwrap()
        .unwrap();
        assert_eq!(
            assignments
                .sites()
                .iter()
                .map(|site| site.output_ordinal())
                .collect::<Vec<_>>(),
            [6, 7]
        );
        assert_eq!(
            assignments.sites()[0].input().data_type(),
            &DataType::Binary
        );
        assert_eq!(
            assignments.sites()[0].storage().unwrap().data_type(),
            &DataType::FixedSizeBinary(4)
        );
        let ast::SetExpr::Select(select) = query.body.as_ref() else {
            panic!("SELECT");
        };
        let ast::SelectItem::SingleColumn(single_column) = &select.projection[7] else {
            panic!("assignment");
        };
        let Some(_) = &single_column.alias else {
            panic!("assignment");
        };
        let expr = &single_column.expression;

        assert_eq!(assignments.sites()[1].source_span(), Some(expr.span()));
    }
    #[test]
    fn merge_delete_only_has_no_data_projection_and_ambiguous_data_declarations_reject() {
        let query = query("SELECT 1, 2, 3, 4, 5, 6, 0, NULL AS v, NULL AS __nr_new_v FROM t");
        let control = novarocks_sql::compiler::SqlCompileControl::unbounded();
        let delete = DmlChangeStreamKind::Merge {
            file_metadata: Some([4, 5]),
            target_columns: source_columns(),
            matched_update: false,
            matched_delete: true,
            not_matched_insert: false,
        };
        assert!(
            mutation_write_assignments(&query, &delete, &[], &control)
                .unwrap()
                .is_none()
        );
        let update = DmlChangeStreamKind::Merge {
            file_metadata: Some([4, 5]),
            target_columns: source_columns(),
            matched_update: true,
            matched_delete: false,
            not_matched_insert: false,
        };
        assert!(
            mutation_write_assignments(&query, &update, &[route(4), route(8)], &control).is_err()
        );
    }
}
