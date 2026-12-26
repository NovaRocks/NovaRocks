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

//! Core-owned Iceberg write preparation and execution primitives.
//!
//! Coordinator DML services own production statement routing and transaction
//! orchestration over these primitives.

use novarocks_sql::column_value_type::ColumnValueType;
use std::collections::HashMap;
use std::sync::Arc;

use crate::catalog_application::resolver::ResolvedTableTarget;
use crate::connector::backend::ResolvedTable;
use crate::query_execution::kernels::DmlExecutionKernel;
use crate::query_execution::planning::write_sink::{
    admit_session_connector_write_target, dml_write_plan_input_for_admitted_target,
};
use novarocks_catalog_types::schema::{ColumnDef, ColumnDefault};
use novarocks_connector_api::connector::{
    ConnectorWriteAdmissionPurpose, ConnectorWriteInputRequest, ConnectorWriteIntent,
};
use novarocks_query::admitted_query_context::QueryExecutionContext;
use novarocks_sql::planning::dml::DmlWriteSinkMode;
use novarocks_sql::planning::query_execution::FrozenConnectorScanIdentity;
use novarocks_sql_parser::ast::Query;
use novarocks_sql_parser::{SYNTHETIC, ast, build};

/// Description and execution bind the same target names and hidden declarations.
pub(crate) fn insert_policy(
    state: &DmlExecutionKernel,
    target: &ResolvedTableTarget,
    write_target: &crate::connector::write_target::ConnectorWriteTargetBinding,
    execution: &QueryExecutionContext,
    connector_context: &novarocks_connector_api::connector::ConnectorRequestContext,
    target_ref: &str,
    mut policies: novarocks_sql::compiler::RelationPolicyFacts,
    table_bindings: &crate::catalog_application::query_bindings::QueryTableBindingStore,
    columns: Vec<String>,
) -> Result<
    Option<Arc<novarocks_sql::compiler::SqlInsertPolicy>>,
    crate::dml::error::DmlExecutionError,
> {
    Ok(if policies.filters.is_empty() {
        None
    } else {
        let relation = novarocks_catalog_types::naming::TableIdentity::new(
            &target.catalog,
            &target.namespace,
            &target.table,
        );
        let control =
            crate::query_execution::planning::sql_compile_control_from_execution(&execution);
        let candidates = policies.catalog_candidates(&relation, &control)?;
        if !candidates.is_empty() {
            policies.qualifications = table_bindings.observe_catalog_qualifications(
                &candidates,
                state.catalog_application().map(Arc::as_ref),
            )?;
        }
        let metadata = write_target.metadata();
        let mut hidden = Vec::new();
        for (ordinal, column) in metadata.schema().fields().iter().enumerate() {
            if metadata
                .planning_facts
                .column_facts()
                .get(ordinal)
                .is_some_and(|fact| {
                    fact.visibility()
                        == novarocks_connector_types::ConnectorTableColumnVisibility::Hidden
                        || fact.role()
                            == novarocks_connector_types::ConnectorTableColumnRole::RowLineageSystem
                })
            {
                let ty = metadata
                    .execution_schema()
                    .binding(ordinal)
                    .ok_or("Missing hidden INSERT column type")?;
                hidden.push((column.name().clone(), ty.clone()));
            }
        }
        let caller = crate::query_execution::completion_facts::caller_access(
            connector_context,
            state.connector_control_host().access_control(),
        )?
        .subject;
        Some(Arc::new(novarocks_sql::compiler::SqlInsertPolicy {
            relation,
            caller,
            hidden,
            facts: policies,
            branch: (target_ref != "main").then(|| target_ref.to_owned()),
            columns,
        }))
    })
}

/// Resolve and prepare the original INSERT through direct asynchronous
/// Connector I/O. The admitted action retains its InitialComputationReservation;
/// this entry neither reserves the old coordinator nor compiles a plan.
pub(crate) async fn prepare_iceberg_write_async(
    state: &DmlExecutionKernel,
    target: &ResolvedTableTarget,
    resolved: ResolvedTable,
    command: Arc<crate::dml::insert::command::InsertCommand>,
    target_ref: &str,
    execution: QueryExecutionContext,
    connector_context: &novarocks_connector_api::connector::ConnectorRequestContext,
    planning_pin: novarocks_connector_api::connector::ConnectorControlPlanningPin,
    begin_receiving: Arc<crate::query_execution::write_session::WriteBeginReceiving>,
) -> Result<PreparedIcebergWrite, crate::dml::error::DmlExecutionError> {
    debug_assert_eq!(target.connector_name.as_str(), "iceberg");
    let context =
        crate::connector::context_for_planning_pin(&planning_pin, connector_context.clone())?;
    let metadata = crate::connector::schema_creation::load_coordinator_table_async(
        planning_pin.binding().metadata().as_ref(),
        novarocks_connector_api::connector::ConnectorTableRequest {
            table: novarocks_connector_types::ConnectorTableIdentity {
                catalog_name: planning_pin.binding().descriptor().catalog_name.clone(),
                namespace: Arc::from(target.namespace.as_str()),
                table: Arc::from(target.table.as_str()),
            },
            resolution:
                novarocks_connector_api::connector::ConnectorTableResolution::StrictBaseTable,
            context,
        },
    )
    .await
    .map_err(|error| error.to_string())?;
    let write_target =
        crate::connector::write_target::ConnectorWriteTargetBinding::new(metadata, planning_pin);
    use super::target_policy::{self, Operation};
    let policies = target_policy::select(
        state,
        target,
        &write_target,
        &execution,
        connector_context,
        Operation::Insert,
    )
    .await?;
    let write_lease = write_target.derive_write_lease()?;
    let intent = ConnectorWriteIntent::Append;
    // The same closed SQL author admits the original connector input before
    // shaping any casts. This is pure work, never a joining metadata wrapper.
    let (write_columns, input) = admit_iceberg_write_input(
        &write_lease,
        target_ref,
        intent,
        connector_context,
        &resolved,
        write_target.metadata(),
    )?;
    let cpu = super::planning_cpu::WritePlanningCpu::new(state, &execution)?;
    let query = cpu
        .run("insert_source", move |_| {
            let source_columns = sql_write_source_columns(&resolved.columns, &write_columns);
            append_source_to_query_for_write(
                &command.source,
                &command.columns,
                &source_columns,
                &write_columns,
            )
            .map_err(crate::dml::error::DmlExecutionError::from)
        })
        .await?;
    let catalog_properties = write_lease.catalog_properties().cloned().ok_or_else(|| {
        "connector write lease has no immutable catalog runtime identity".to_string()
    })?;
    // The same original receiving source stores the plan/session before the
    // Connector child Future's Drop. The action retains this Arc and observes
    // its local health until actual exit; this phase owns only an alias.
    let write_session =
        crate::query_execution::write_session::ConnectorWriteSession::begin_async_in(
            write_target.derive_write_stack_lease(state.connector_control_host())?,
            catalog_properties,
            connector_write_begin_request(
                target,
                target_ref,
                intent,
                input,
                ConnectorWriteAdmissionPurpose::OrdinaryDml,
                novarocks_connector_api::connector::write_stack::ConnectorWriteSessionFlavor::Ordinary,
                connector_context.clone(),
            )?,
            begin_receiving.as_ref(),
        )
        .await
        .map_err(|error| format!("begin connector write session: {error}"))?;
    let (sql_write_input, table_bindings) =
        bind_iceberg_session_write_input(target, &write_target, &write_session)?;
    let insert_policy = insert_policy(
        state,
        target,
        &write_target,
        &execution,
        connector_context,
        target_ref,
        policies,
        &table_bindings,
        sql_write_input
            .write_field_declarations()
            .map(|(name, _, _)| name.to_owned())
            .collect(),
    )?;
    // Preserve the original RefHead observation and branch validation order.
    // The write session retains its connector-sealed base independently.
    let facts = crate::connector::metadata_read_reference_facts_with_planning_pin_async(
        write_target.planning_pin().clone(),
        connector_context.clone(),
        write_target.identity().namespace.as_ref(),
        write_target.identity().table.as_ref(),
    )
    .await?;
    let _base_snapshot_id = if target_ref == "main" {
        facts.current_snapshot_id()
    } else {
        Some(
            facts
                .named_references()
                .iter()
                .find(|reference| reference.name.as_ref() == target_ref)
                .map(|reference| reference.snapshot_id)
                .ok_or_else(|| {
                    format!("iceberg ref: branch '{target_ref}' not found in table metadata")
                })?,
        )
    };
    Ok(finish_iceberg_prepared_write(
        state,
        target,
        query,
        sql_write_input,
        insert_policy,
        table_bindings,
        Some(execution),
        connector_context,
        write_session,
    ))
}

fn bind_iceberg_session_write_input(
    target: &ResolvedTableTarget,
    write_target: &crate::connector::write_target::ConnectorWriteTargetBinding,
    write_session: &crate::query_execution::write_session::ConnectorWriteSession,
) -> Result<
    (
        novarocks_sql::planning::dml::DmlWritePlanInput,
        Arc<crate::catalog_application::query_bindings::QueryTableBindingStore>,
    ),
    String,
> {
    // The plan's target is the one the session sealed: its input shape carries
    // the connector's field tokens for the very handle the writer carries, so
    // the plan and that writer's recipe cannot name two different signings.
    let session_target = sole_session_write_target(write_session)?;
    let table_bindings =
        Arc::new(crate::catalog_application::query_bindings::QueryTableBindingStore::try_new()?);
    let target_binding = admit_session_connector_write_target(
        table_bindings.as_ref(),
        FrozenConnectorScanIdentity::new(
            target.catalog.clone(),
            target.namespace.clone(),
            target.table.clone(),
        ),
        session_target,
        write_target.planning_pin().clone(),
    )?;
    let sql_write_input = dml_write_plan_input_for_admitted_target(
        table_bindings.as_ref(),
        target_binding,
        DmlWriteSinkMode::Data,
        novarocks_sql::planning::dml::ConnectorWriteInputBinding::RootOutputByOrdinal,
    )?;

    Ok((sql_write_input, table_bindings))
}

fn finish_iceberg_prepared_write(
    state: &DmlExecutionKernel,
    target: &ResolvedTableTarget,
    query: Query,
    sql_write_input: novarocks_sql::planning::dml::DmlWritePlanInput,
    insert_policy: Option<Arc<novarocks_sql::compiler::SqlInsertPolicy>>,
    table_bindings: Arc<crate::catalog_application::query_bindings::QueryTableBindingStore>,
    execution: Option<QueryExecutionContext>,
    connector_context: &novarocks_connector_api::connector::ConnectorRequestContext,
    write_session: Arc<crate::query_execution::write_session::ConnectorWriteSession>,
) -> PreparedIcebergWrite {
    let semantic_binding = FrozenIcebergWriteSemanticBinding {
        state: state.clone(),
        target: target.clone(),
        query: Arc::new(query),
        insert_policy,
        sql_write_input,
        table_bindings,
        execution,
        connector_context: connector_context.clone(),
        write_session,
    };
    PreparedIcebergWrite {
        semantic_binding: Arc::new(semantic_binding),
    }
}

/// Build the begin request for one distributed write.
///
/// The table is named the way the connector parses it -- namespace-qualified,
/// last dot separating the table -- so a multi-level namespace round-trips
/// instead of losing its trailing level.
pub(crate) fn connector_write_begin_request(
    target: &ResolvedTableTarget,
    target_ref: &str,
    intent: ConnectorWriteIntent,
    input: ConnectorWriteInputRequest,
    purpose: ConnectorWriteAdmissionPurpose,
    flavor: novarocks_connector_api::connector::write_stack::ConnectorWriteSessionFlavor,
    context: novarocks_connector_api::connector::ConnectorRequestContext,
) -> Result<novarocks_connector_api::connector::write_stack::ConnectorWriteBeginRequest, String> {
    connector_write_begin_request_on_base(
        target, target_ref, intent, input, purpose, None, flavor, context,
    )
}

/// The same request, opened on an exact connector-issued base version.
///
/// An application-document publication must name the base its declaration was
/// built against, so the connector can refuse a session that would publish onto
/// a different one.
pub(crate) fn connector_write_begin_request_on_base(
    target: &ResolvedTableTarget,
    target_ref: &str,
    intent: ConnectorWriteIntent,
    input: ConnectorWriteInputRequest,
    purpose: ConnectorWriteAdmissionPurpose,
    base: Option<novarocks_connector_api::connector::ConnectorWriteBaseVersion>,
    flavor: novarocks_connector_api::connector::write_stack::ConnectorWriteSessionFlavor,
    context: novarocks_connector_api::connector::ConnectorRequestContext,
) -> Result<novarocks_connector_api::connector::write_stack::ConnectorWriteBeginRequest, String> {
    Ok(
        novarocks_connector_api::connector::write_stack::ConnectorWriteBeginRequest {
            catalog_session: Default::default(),
            table: Arc::from(format!("{}.{}", target.namespace, target.table).as_str()),
            target_ref: novarocks_connector_api::connector::ConnectorWriteTargetRef::parse(
                target_ref,
            )
            .map_err(|error| format!("validate connector write target ref: {error}"))?,
            intent,
            purpose,
            input,
            base,
            flavor,
            context,
        },
    )
}

/// The sole logical target an ordinary single-target write session sealed.
pub(crate) fn sole_session_write_target(
    session: &crate::query_execution::write_session::ConnectorWriteSession,
) -> Result<&novarocks_connector_api::connector::write_stack::ConnectorWriteTargetPlan, String> {
    session.sole_target()
}

// Resolve an opaque Iceberg write target through the connector metadata
// capability owned by the exact generation observed at write admission.
// Core only forwards the target identity; it never builds a handle payload.

pub(crate) struct PreparedIcebergWrite {
    semantic_binding: Arc<FrozenIcebergWriteSemanticBinding>,
}

impl PreparedIcebergWrite {
    /// Compile only after the original action has installed this Prepared and
    /// session in its stable source. The phase Future merely borrows them.
    pub(crate) async fn prepare_assembly_for_execution_async(
        &self,
        connector_source: &crate::query_execution::completion_facts::CoordinatorCompletionCustody,
        query_options: Option<novarocks_rpc_codec::lifecycle::QueryOptions>,
    ) -> Result<
        crate::query_execution::compiler::PreparedDmlWriteAssembly,
        crate::dml::error::DmlExecutionError,
    > {
        let execution = self.semantic_binding.execution.as_ref().ok_or_else(|| {
            "async Iceberg write compilation requires the original admitted execution".to_string()
        })?;
        crate::query_execution::compiler::prepare_query_as_iceberg_write_with_write_session_async(
            &self.semantic_binding.state,
            Some(&self.semantic_binding.target.catalog),
            &self.semantic_binding.target.namespace,
            Arc::clone(&self.semantic_binding.query),
            self.semantic_binding.sql_write_input.clone(),
            self.semantic_binding.insert_policy.clone(),
            Arc::clone(&self.semantic_binding.table_bindings),
            query_options,
            novarocks_sql::compiler::RootDistributionRequirement::Any,
            execution,
            &self.semantic_binding.connector_context,
            Arc::clone(&self.semantic_binding.write_session),
            &[],
            connector_source,
            crate::query_execution::completion_facts::SystemTableSourcePolicy::Query,
        )
        .await
    }
}

/// Prepared execution payload consumed by coordinator DML adapters.
///
/// This type owns no SQL routing or application transaction policy. The
/// coordinator DML services drive production statement lifecycles.
/// First-admission write semantics retained until its one round. It
/// intentionally contains no fragments, splits, writer cohorts,
/// Runtime-filter layout, schedule, bundle, or request.
struct FrozenIcebergWriteSemanticBinding {
    insert_policy: Option<Arc<novarocks_sql::compiler::SqlInsertPolicy>>,
    state: DmlExecutionKernel,
    target: ResolvedTableTarget,
    query: Arc<Query>,
    sql_write_input: novarocks_sql::planning::dml::DmlWritePlanInput,
    table_bindings: Arc<crate::catalog_application::query_bindings::QueryTableBindingStore>,
    execution: Option<QueryExecutionContext>,
    connector_context: novarocks_connector_api::connector::ConnectorRequestContext,
    /// The one commit authority for this statement. Every round of this
    /// statement encodes the same sealed recipes from it.
    write_session: Arc<crate::query_execution::write_session::ConnectorWriteSession>,
}

/// Admit the complete connector-declared input before shaping INSERT source
/// expressions. This opens no write session and performs no external effect.
pub(crate) fn build_iceberg_write_plan(
    write_lease: &novarocks_connector_api::connector::ConnectorWrite,
    target_ref: &str,
    intent: ConnectorWriteIntent,
    connector_context: &novarocks_connector_api::connector::ConnectorRequestContext,
    resolved: &ResolvedTable,
    insert_columns: &[String],
    source: &Query,
    metadata: &novarocks_connector_api::connector::ConnectorTableMetadata,
) -> Result<(Query, ConnectorWriteInputRequest), String> {
    let (write_columns, input) = admit_iceberg_write_input(
        write_lease,
        target_ref,
        intent,
        connector_context,
        resolved,
        metadata,
    )?;
    let source_columns = sql_write_source_columns(&resolved.columns, &write_columns);
    let query =
        append_source_to_query_for_write(source, insert_columns, &source_columns, &write_columns)?;
    Ok((query, input))
}

fn admit_iceberg_write_input(
    write_lease: &novarocks_connector_api::connector::ConnectorWrite,
    target_ref: &str,
    intent: ConnectorWriteIntent,
    connector_context: &novarocks_connector_api::connector::ConnectorRequestContext,
    resolved: &ResolvedTable,
    metadata: &novarocks_connector_api::connector::ConnectorTableMetadata,
) -> Result<(Vec<ColumnDef>, ConnectorWriteInputRequest), String> {
    let write_columns = insert_columns_from_connector_metadata(
        metadata,
        &write_defaults_by_name(&resolved.columns),
    )?;
    let input = ConnectorWriteInputRequest::Data {
        fields: write_columns
            .iter()
            .map(|column| {
                let ordinal = metadata
                    .schema()
                    .fields()
                    .iter()
                    .position(|field| field.name() == &column.name)
                    .ok_or_else(|| "INSERT target is absent from its signed metadata".to_owned())?;
                crate::connector::connector_write_input(metadata, ordinal)
            })
            .collect::<Result<Vec<_>, String>>()?,
    };
    // This admission trait signs input and checks connector-owned frozen facts;
    // it cannot open writers, register a session, or perform an external effect.
    // Keep the original request for begin_write after shaping succeeds.
    match write_lease
        .prepare_write(
            novarocks_connector_api::connector::ConnectorWritePreparationRequest {
                table: metadata.table.clone(),
                target_ref: novarocks_connector_api::connector::ConnectorWriteTargetRef::parse(
                    target_ref,
                )
                .map_err(|error| error.to_string())?,
                intent,
                purpose: ConnectorWriteAdmissionPurpose::OrdinaryDml,
                input: input.clone(),
                context: connector_context.clone(),
            },
        )
        .map_err(|error| error.to_string())?
    {
        novarocks_connector_api::connector::ConnectorWritePreparationOutcome::Prepared(_) => (),
        novarocks_connector_api::connector::ConnectorWritePreparationOutcome::Denied(error) => {
            return Err(format!("Iceberg write admission denied: {error}"));
        }
    }
    Ok((write_columns, input))
}

/// Only the SQL target columns are visible when shaping the source.
fn sql_write_source_columns(
    source_columns: &[ColumnDef],
    write_columns: &[ColumnDef],
) -> Vec<ColumnDef> {
    source_columns
        .iter()
        .filter(|source| {
            write_columns
                .iter()
                .any(|target| target.name.eq_ignore_ascii_case(&source.name))
        })
        .cloned()
        .collect()
}

fn append_source_to_query_for_write(
    source: &Query,
    insert_columns: &[String],
    source_columns: &[ColumnDef],
    write_columns: &[ColumnDef],
) -> Result<Query, String> {
    if let Some(query) = crate::dml::insert::shape_typed_write_source(
        source,
        insert_columns,
        source_columns,
        write_columns,
    )? {
        return Ok(query);
    }
    if insert_columns.is_empty() && same_column_sequence(source_columns, write_columns)? {
        Ok(source.clone())
    } else {
        wrap_insert_query_with_write_projection(
            source,
            insert_columns,
            source_columns,
            write_columns,
        )
    }
}

fn wrap_insert_query_with_write_projection(
    query: &Query,
    insert_columns: &[String],
    source_columns: &[ColumnDef],
    write_columns: &[ColumnDef],
) -> Result<Query, String> {
    let insert_idx_by_target = if insert_columns.is_empty() {
        std::collections::HashMap::new()
    } else {
        insert_column_index_by_target_name(insert_columns, write_columns)?
    };
    let source_alias = "__nr_insert_src";
    let mut projection = Vec::with_capacity(write_columns.len());
    for (write_idx, column) in write_columns.iter().enumerate() {
        let target_name = novarocks_catalog_types::naming::normalize_identifier(&column.name)?;
        let source = if let Some(source_idx) = insert_idx_by_target.get(&target_name) {
            Some((*source_idx, insert_columns[*source_idx].as_str()))
        } else if insert_columns.is_empty() {
            source_index_for_write_column(column, write_idx, source_columns, write_columns)
                .map(|index| (index, source_columns[index].name.as_str()))
        } else {
            None
        };
        let expression = match source {
            Some((ordinal, name)) => build::column(
                build::ident(source_alias, true),
                build::ident_at(name, true, insert_source_expression_span(query, ordinal)),
            ),
            None => crate::dml::insert::omitted_insert_expr(column)?,
        };
        projection.push(build::item(
            expression,
            Some(build::ident(&column.name, true)),
        ));
    }
    let alias_source_columns = if insert_columns.is_empty() {
        source_columns
            .iter()
            .map(|column| column.name.as_str())
            .collect::<Vec<_>>()
    } else {
        insert_columns
            .iter()
            .map(String::as_str)
            .collect::<Vec<_>>()
    };
    let alias_source_columns = alias_source_columns
        .into_iter()
        .map(|name| build::ident(name, true))
        .collect::<Vec<_>>();
    let alias_source_columns = (!alias_source_columns.is_empty()).then_some(alias_source_columns);
    let wrapped = build::query(ast::SetExpr::Select(
        novarocks_sql_parser::ast::AstBox::new(
            build::select(
                projection,
                Some(build::alias(
                    build::derived(query.clone()),
                    build::ident(source_alias, true),
                    alias_source_columns,
                )),
                None,
                None,
            )
            .map_err(|error| error.to_string())?,
        ),
    ));
    Ok(wrapped)
}

/// A direct SELECT output has one user expression that the outer cast derives
/// from. Other query shapes have no unique source expression for that output.
fn insert_source_expression_span(query: &Query, ordinal: usize) -> novarocks_sql_parser::Span {
    match query.body.as_ref() {
        ast::SetExpr::Select(select) => {
            select
                .projection
                .get(ordinal)
                .map_or(SYNTHETIC, |item| match item {
                    ast::SelectItem::SingleColumn(column) => column.expression.span(),
                    _ => SYNTHETIC,
                })
        }
        ast::SetExpr::Query(subquery) => {
            let query = &subquery.query;
            insert_source_expression_span(query, ordinal)
        }
        _ => SYNTHETIC,
    }
}

fn same_column_sequence(left: &[ColumnDef], right: &[ColumnDef]) -> Result<bool, String> {
    if left.len() != right.len() {
        return Ok(false);
    }
    for (source, target) in left.iter().zip(right) {
        let source_type = source
            .declared_value_type()
            .map_err(|error| error.to_string())?;
        let target_type = target
            .declared_value_type()
            .map_err(|error| error.to_string())?;
        if !source.name.eq_ignore_ascii_case(&target.name) || source_type != target_type {
            return Ok(false);
        }
    }
    Ok(true)
}

fn source_index_for_write_column(
    write_column: &ColumnDef,
    write_idx: usize,
    source_columns: &[ColumnDef],
    write_columns: &[ColumnDef],
) -> Option<usize> {
    source_columns
        .iter()
        .position(|source| source.name.eq_ignore_ascii_case(&write_column.name))
        .or_else(|| {
            (source_columns.len() == write_columns.len() && write_idx < source_columns.len())
                .then_some(write_idx)
        })
}

/// Derive the INSERT write columns from neutral connector facts.
///
/// This replaces reading the connector's Iceberg schema. Two facts make the
/// substitution exact rather than approximate:
///
/// - `ConnectorTableMetadata::schema` is the full physical Arrow schema.
///   Hidden columns (the IMV apply key, declared aggregate-state columns) are
///   *marked* in the planning facts rather than filtered out of the schema, so
///   the field set here is the same one `current_schema()` produced.
/// - Optional planning `write_input` carries the Connector's complete signed W
///   and independent storage T. SQL columns use its exact execution type W;
///   the original request retains T for writer validation and byte adaptation.
///   Without a separate write declaration, the complete execution-schema
///   binding authors the Exact input. Arrow carriers never infer a domain.
///
/// Write defaults keep coming from the resolved SQL table columns, unchanged.
fn insert_columns_from_connector_metadata(
    metadata: &novarocks_connector_api::connector::ConnectorTableMetadata,
    write_defaults: &HashMap<String, ColumnDefault>,
) -> Result<Vec<ColumnDef>, String> {
    let column_facts = metadata.planning_facts.column_facts();
    metadata
        .schema()
        .fields()
        .iter()
        .enumerate()
        // The neutral schema is the read schema: it carries the Iceberg
        // metadata columns (`_file`, `_pos`, row-lineage) that a scan exposes
        // but that are not part of the table's declared column list. SQL column
        // binding must see only declared columns, so drop the ones the connector
        // marked as system columns. Hidden-but-declared columns (the IMV apply
        // key, aggregate-state columns) are `Ordinary` and stay.
        .filter(|(ordinal, _)| {
            column_facts.get(*ordinal).is_none_or(|fact| {
                fact.role() != novarocks_connector_types::ConnectorTableColumnRole::RowLineageSystem
            })
        })
        .map(|(ordinal, field)| {
            crate::connector::connector_write_column(
                metadata,
                ordinal,
                write_defaults.get(field.name()).cloned(),
            )
        })
        .collect()
}

/// Index already-neutral write defaults by column name.
fn write_defaults_by_name(columns: &[ColumnDef]) -> HashMap<String, ColumnDefault> {
    columns
        .iter()
        .filter_map(|column| {
            column
                .write_default
                .as_ref()
                .map(|value| (column.name.clone(), value.clone()))
        })
        .collect()
}

fn insert_column_index_by_target_name(
    insert_columns: &[String],
    target_columns: &[ColumnDef],
) -> Result<std::collections::HashMap<String, usize>, String> {
    let mut target_names = std::collections::HashSet::with_capacity(target_columns.len());
    for column in target_columns {
        target_names.insert(novarocks_catalog_types::naming::normalize_identifier(
            &column.name,
        )?);
    }

    let mut mapping = std::collections::HashMap::with_capacity(insert_columns.len());
    for (idx, column) in insert_columns.iter().enumerate() {
        let normalized = novarocks_catalog_types::naming::normalize_identifier(column)?;
        if !target_names.contains(&normalized) {
            return Err(format!("unknown INSERT column `{column}`"));
        }
        if mapping.insert(normalized.clone(), idx).is_some() {
            return Err(format!("duplicate INSERT column `{column}`"));
        }
    }
    Ok(mapping)
}

#[allow(
    dead_code,
    reason = "Retained for staged query-execution DML recovery and connector wiring."
)]
fn target_string(t: &ResolvedTableTarget) -> String {
    format!("{}.{}.{}", t.catalog, t.namespace, t.table)
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::datatypes::{DataType, Field, Fields};
    use novarocks_catalog_types::schema::ColumnDefault;
    use novarocks_connector_types::ConnectorTableHandle;
    use novarocks_sql_parser::{ast, printer};

    fn test_column(
        name: &str,
        data_type: DataType,
        write_default: Option<ColumnDefault>,
    ) -> novarocks_catalog_types::schema::ColumnDef {
        novarocks_catalog_types::schema::ColumnDef {
            name: name.to_string(),
            data_type,
            nullable: true,
            write_default,
            logical_type: None,
        }
    }

    pub(super) fn write_metadata(
        fields: Vec<Field>,
        bindings: Vec<novarocks_scalar_types::FunctionValueType>,
    ) -> novarocks_connector_api::connector::ConnectorTableMetadata {
        use novarocks_connector_types::{
            CatalogName, ConnectorTableDefinitionFacts, ConnectorTableIdentity,
            ConnectorTablePlanningFacts,
        };

        let selected_catalog_name = CatalogName::parse("writer_domain_test").expect("instance");
        crate::connector::schema_creation::declared_test_metadata(
            novarocks_connector_api::connector::ConnectorTableMetadataHeader {
                identity: ConnectorTableIdentity {
                    catalog_name: selected_catalog_name.clone(),
                    namespace: Arc::from("db"),
                    table: Arc::from("target"),
                },
                planning_facts: ConnectorTablePlanningFacts::empty(),
                definition_facts: ConnectorTableDefinitionFacts::empty(),
                version: None,
                statistics_data_version: None,
                table: ConnectorTableHandle::try_new(
                    selected_catalog_name,
                    bytes::Bytes::from_static(b"target"),
                )
                .expect("checked table handle"),
            },
            Arc::new(arrow::datatypes::Schema::new(fields)),
            bindings,
        )
    }

    #[test]
    fn metadata_write_columns_preserve_authored_domains_defaults_and_nested_facts() {
        use novarocks_scalar_types::{FunctionValueType, ValueLogicalType};

        let cases = [
            (DataType::FixedSizeBinary(16), ValueLogicalType::Uuid),
            (DataType::LargeBinary, ValueLogicalType::Variant),
            (DataType::FixedSizeBinary(16), ValueLogicalType::LargeInt),
            (DataType::FixedSizeBinary(16), ValueLogicalType::Physical),
            (DataType::LargeBinary, ValueLogicalType::Physical),
            (DataType::Binary, ValueLogicalType::Physical),
        ];
        for (carrier, domain) in cases {
            let authored = FunctionValueType::try_with_logical_type(carrier, true, domain)
                .expect("authored connector field type");
            let metadata = write_metadata(
                vec![authored.try_to_field("Value").expect("field")],
                vec![authored.clone()],
            );
            let defaults = HashMap::from([("Value".to_string(), ColumnDefault::Null)]);
            let columns = insert_columns_from_connector_metadata(&metadata, &defaults)
                .expect("exact metadata columns");
            assert_eq!(columns.len(), 1);
            assert_eq!(columns[0].name, "Value");
            assert_eq!(columns[0].write_default, Some(ColumnDefault::Null));
            assert_eq!(
                columns[0].declared_value_type().expect("column type"),
                authored
            );
            assert_eq!(
                columns[0]
                    .declared_value_type()
                    .expect("column type")
                    .try_to_field("Value")
                    .expect("write request field"),
                *metadata.schema().field(0),
            );
        }

        use novarocks_scalar_types::{
            ValueField, ValueKind, ValueLayout, ValueTypeRef, ValueTypeStorageLifetime as S,
        };
        let child =
            ValueTypeRef::try_new(ValueKind::Nominal(ValueLogicalType::Uuid), false, S::pure())
                .unwrap();
        let layout = DataType::Struct(
            vec![Arc::new(Field::new(
                "nested_uuid",
                DataType::FixedSizeBinary(16),
                false,
            ))]
            .into(),
        );
        let nested = FunctionValueType::try_from_value(
            ValueTypeRef::try_new(
                ValueKind::Struct(
                    vec![ValueField::new("nested_uuid", child, S::pure())].into_boxed_slice(),
                ),
                false,
                S::pure(),
            )
            .unwrap(),
            ValueLayout::try_new(&layout, S::pure()).unwrap(),
        )
        .unwrap();
        let metadata = write_metadata(
            vec![nested.try_to_field("nested").expect("nested field")],
            vec![nested.clone()],
        );
        let columns = insert_columns_from_connector_metadata(&metadata, &HashMap::new())
            .expect("complete nested write type");
        assert_eq!(
            columns[0].declared_value_type().expect("nested column"),
            nested
        );
    }

    #[test]
    fn metadata_write_columns_refuse_invalid_declarations_and_ignore_generic_tags() {
        use novarocks_scalar_types::{FunctionValueType, ValueLogicalType as L};
        for (carrier, logical) in [
            (DataType::Binary, L::Uuid),
            (DataType::FixedSizeBinary(16), L::Variant),
        ] {
            assert!(FunctionValueType::try_with_logical_type(carrier, true, logical).is_err());
        }
        let ty = FunctionValueType::new(DataType::Binary, true);
        let metadata = write_metadata(
            vec![Field::new("v", DataType::Binary, true).with_metadata(
                std::collections::HashMap::<String, String>::from([(
                    "nr_logical_type".into(),
                    "unknown".into(),
                )]),
            )],
            vec![ty.clone()],
        );
        let columns = insert_columns_from_connector_metadata(&metadata, &HashMap::new()).unwrap();
        assert_eq!(columns[0].declared_value_type().unwrap(), ty);
    }

    #[test]
    fn write_carrier_override_cannot_erase_an_authored_uuid_domain() {
        use novarocks_scalar_types::{FunctionValueType, ValueLogicalType};

        let uuid = FunctionValueType::try_with_logical_type(
            DataType::FixedSizeBinary(16),
            true,
            ValueLogicalType::Uuid,
        )
        .expect("UUID type");
        let metadata = write_metadata(
            vec![uuid.try_to_field("v").expect("UUID field")],
            vec![uuid.clone()],
        );
        let error = novarocks_connector_types::ConnectorWriteFieldRequest::try_new_typed(
            Field::new("v", DataType::Binary, true),
            novarocks_scalar_types::FunctionValueType::new(DataType::Binary, true),
        )
        .unwrap()
        .with_storage_type(uuid.clone())
        .expect_err("nominal UUID cannot grant a plain binary projection");
        assert_eq!(
            error.kind(),
            novarocks_connector_types::ConnectorErrorKind::InvalidRequest
        );
        assert_eq!(metadata.execution_schema().binding(0), Some(&uuid));
        // This fixture authors no optional planning override. Its complete
        // execution binding remains the authority for the UUID domain.
        assert!(metadata.planning_facts.column_facts().is_empty());
        assert_eq!(metadata.schema().fields().len(), 1);
        let columns = insert_columns_from_connector_metadata(&metadata, &HashMap::new()).unwrap();
        assert_eq!(columns[0].declared_value_type().unwrap(), uuid);
    }

    #[test]
    fn write_column_matching_and_casts_do_not_infer_domains_from_carriers() {
        use novarocks_scalar_types::{FunctionValueType, ValueLogicalType};

        for (carrier, domain, spelling) in [
            (
                DataType::FixedSizeBinary(16),
                ValueLogicalType::LargeInt,
                "LARGEINT",
            ),
            (DataType::LargeBinary, ValueLogicalType::Variant, "VARIANT"),
        ] {
            let declared = ColumnDef::from_value_type(
                "v".into(),
                FunctionValueType::try_with_logical_type(carrier.clone(), true, domain)
                    .expect("declared source"),
                None,
            )
            .expect("semantic column");
            let plain = test_column("v", carrier, None);
            assert!(
                !same_column_sequence(
                    std::slice::from_ref(&declared),
                    std::slice::from_ref(&plain)
                )
                .expect("checked columns")
            );
            assert_eq!(
                printer::print_type(
                    &novarocks_sql::sql_type_syntax(&declared.declared_value_type().unwrap())
                        .expect("declared type")
                )
                .unwrap(),
                spelling
            );
            assert_eq!(
                printer::print_type(
                    &novarocks_sql::sql_type_syntax(&plain.declared_value_type().unwrap())
                        .expect("plain type")
                )
                .unwrap(),
                "VARBINARY"
            );
        }
        let uuid = ColumnDef::from_value_type(
            "v".into(),
            FunctionValueType::try_with_logical_type(
                DataType::FixedSizeBinary(16),
                true,
                ValueLogicalType::Uuid,
            )
            .expect("UUID source"),
            None,
        )
        .expect("UUID column");
        assert_eq!(
            novarocks_sql::sql_type_syntax(&uuid.declared_value_type().unwrap())
                .expect_err("UUID is not a numeric DDL type")
                .to_string(),
            "UUID has no SQL DDL type spelling"
        );
    }

    pub(super) fn parse_query(sql: &str) -> Query {
        let query = novarocks_sql_parser::parser::parse_query(sql).expect("parse query");
        query.clone()
    }

    fn test_map_type(key: DataType, value: DataType) -> DataType {
        DataType::Map(
            Arc::new(Field::new(
                "entries",
                DataType::Struct(Fields::from(vec![
                    Arc::new(Field::new("key", key, false)),
                    Arc::new(Field::new("value", value, true)),
                ])),
                false,
            )),
            false,
        )
    }

    fn rows_query(rows: Vec<Vec<ast::Expr>>) -> Query {
        build::query(build::values(rows).expect("nonempty VALUES fixture"))
    }

    fn test_struct_type(fields: Vec<(&str, DataType)>) -> DataType {
        DataType::Struct(Fields::from(
            fields
                .into_iter()
                .map(|(name, data_type)| Arc::new(Field::new(name, data_type, true)))
                .collect::<Vec<_>>(),
        ))
    }

    #[test]
    fn append_source_to_query_values_reorders_columns_and_fills_defaults() {
        let target_columns = vec![
            test_column("a", DataType::Int32, None),
            test_column("b", DataType::Int32, Some(ColumnDefault::Int32(5))),
            test_column("c", DataType::Int32, None),
        ];
        let source = rows_query(vec![vec![
            build::number("30").unwrap(),
            build::number("10").unwrap(),
        ]]);

        let query = append_source_to_query_for_write(
            &source,
            &["c".to_string(), "a".to_string()],
            &target_columns,
            &target_columns,
        )
        .expect("append source query");

        let ast::SetExpr::Values(values) = query.body.as_ref() else {
            panic!(
                "expected VALUES query, got: {}",
                printer::print_query(&query).unwrap()
            );
        };
        let row = values.rows.first().expect("one row");
        let rendered: Vec<String> = ast::ValuesRowCells::new(row)
            .iter()
            .map(|expr| printer::print_expression(expr).unwrap())
            .collect();
        assert_eq!(rendered, vec!["10", "5", "30"]);
    }

    #[test]
    fn append_source_to_query_values_preserves_original_literals_for_typed_assignment() {
        let target_columns = vec![
            test_column("id", DataType::Int64, None),
            test_column("region", DataType::Utf8, None),
            test_column("amount", DataType::Float64, None),
        ];
        let source = rows_query(vec![
            vec![
                build::number("1").unwrap(),
                build::string("us"),
                build::number("10.5").unwrap(),
            ],
            vec![
                build::number("2").unwrap(),
                build::string("eu"),
                build::number("20").unwrap(),
            ],
        ]);

        let query =
            append_source_to_query_for_write(&source, &[], &target_columns, &target_columns)
                .expect("append source query");

        let ast::SetExpr::Values(values) = query.body.as_ref() else {
            panic!(
                "expected VALUES query, got: {}",
                printer::print_query(&query).unwrap()
            );
        };
        let first_row: Vec<String> = ast::ValuesRowCells::new(&values.rows[0])
            .iter()
            .map(|expr| printer::print_expression(expr).unwrap())
            .collect();
        let second_row: Vec<String> = ast::ValuesRowCells::new(&values.rows[1])
            .iter()
            .map(|expr| printer::print_expression(expr).unwrap())
            .collect();
        assert_eq!(first_row, vec!["1", "'us'", "DECIMAL '10.5'"]);
        assert_eq!(second_row, vec!["2", "'eu'", "20"]);
    }

    #[test]
    fn append_source_to_query_values_does_not_position_fill_added_middle_column() {
        let source_columns = vec![
            test_column("id", DataType::Int32, None),
            test_column("amount", DataType::Int32, None),
        ];
        let write_columns = vec![
            test_column("id", DataType::Int32, None),
            test_column("category", DataType::Utf8, None),
            test_column("amount", DataType::Int32, None),
        ];
        let source = rows_query(vec![vec![
            build::number("1").unwrap(),
            build::number("10").unwrap(),
        ]]);

        let query = append_source_to_query_for_write(&source, &[], &source_columns, &write_columns)
            .expect("append source query");

        let ast::SetExpr::Values(values) = query.body.as_ref() else {
            panic!(
                "expected VALUES query, got: {}",
                printer::print_query(&query).unwrap()
            );
        };
        let row: Vec<String> = ast::ValuesRowCells::new(&values.rows[0])
            .iter()
            .map(|expr| printer::print_expression(expr).unwrap())
            .collect();
        assert_eq!(row, vec!["1", "NULL", "10"]);
    }

    #[test]
    fn spi5b_write_projection_excludes_execution_only_read_fields() {
        let source_columns = vec![
            test_column("id", DataType::Int32, None),
            test_column("value", DataType::Utf8, None),
            test_column("_file", DataType::Utf8, None),
            test_column("_pos", DataType::Int64, None),
        ];
        let write_columns = vec![
            test_column("id", DataType::Int32, None),
            test_column("value", DataType::Utf8, None),
        ];

        let source = sql_write_source_columns(&source_columns, &write_columns);
        assert_eq!(
            source
                .iter()
                .map(|column| column.name.as_str())
                .collect::<Vec<_>>(),
            vec!["id", "value"]
        );
    }

    #[test]
    fn append_source_to_query_values_preserves_backslash_string_literals() {
        let target_columns = vec![test_column("region", DataType::Utf8, None)];
        let source = rows_query(vec![vec![build::string(r"e\f")]]);

        let query =
            append_source_to_query_for_write(&source, &[], &target_columns, &target_columns)
                .expect("append source query");

        let ast::SetExpr::Values(values) = query.body.as_ref() else {
            panic!(
                "expected VALUES query, got: {}",
                printer::print_query(&query).unwrap()
            );
        };
        let ast::Expr::Literal(value) = ast::ValuesRowCells::new(&values.rows[0]).get(0).unwrap()
        else {
            panic!("original source string literal");
        };
        let ast::LiteralKind::String(s) = &value.kind else {
            panic!("expected single-quoted string");
        };
        assert_eq!(s, r"e\f");
    }

    #[test]
    fn append_source_to_query_values_retains_binary_target_source_text_until_typed_conversion() {
        let target_columns = vec![test_column("payload", DataType::Binary, None)];
        let source = rows_query(vec![vec![build::string(
            novarocks_sql::literal::bytes_to_latin1_string(&[0xab, 0x01]),
        )]]);

        let query =
            append_source_to_query_for_write(&source, &[], &target_columns, &target_columns)
                .expect("append source query");

        let ast::SetExpr::Values(values) = query.body.as_ref() else {
            panic!(
                "expected VALUES query, got: {}",
                printer::print_query(&query).unwrap()
            );
        };
        let ast::Expr::Literal(value) = ast::ValuesRowCells::new(&values.rows[0]).get(0).unwrap()
        else {
            panic!("original literal");
        };
        let ast::LiteralKind::String(s) = &value.kind else {
            panic!("original string source");
        };
        assert_eq!(
            novarocks_sql::literal::latin1_string_to_bytes(s).unwrap(),
            [0xab, 0x01]
        );
    }

    #[test]
    fn append_source_to_query_values_rejects_column_list_width_mismatch() {
        let target_columns = vec![
            test_column("a", DataType::Int32, None),
            test_column("b", DataType::Int32, None),
        ];
        let source = rows_query(vec![vec![
            build::number("1").unwrap(),
            build::number("2").unwrap(),
        ]]);

        let err = append_source_to_query_for_write(
            &source,
            &["a".to_string()],
            &target_columns,
            &target_columns,
        )
        .expect_err("extra value must be rejected");
        assert!(
            err.contains("expected 1 values for column list, got 2"),
            "got: {err}"
        );
    }

    #[test]
    fn append_source_to_query_from_query_column_list_wraps_projection() {
        let target_columns = vec![
            test_column("a", DataType::Int32, None),
            test_column("b", DataType::Int32, Some(ColumnDefault::Int32(7))),
            test_column("c", DataType::Int32, None),
        ];
        let source = parse_query("SELECT x, y FROM src");

        let query = append_source_to_query_for_write(
            &source,
            &["c".to_string(), "a".to_string()],
            &target_columns,
            &target_columns,
        )
        .expect("append source query");

        use ast::SyntaxEq;
        let expected = parse_query(
            "SELECT \"__nr_insert_src\".\"a\" AS \"a\", 7 AS \"b\", \"__nr_insert_src\".\"c\" AS \"c\" FROM (SELECT x, y FROM src) AS \"__nr_insert_src\"(\"c\", \"a\")",
        );
        assert!(
            query.syntax_eq(&expected),
            "unexpected INSERT target projection: {query:#?}"
        );
        let ast::SetExpr::Select(outer) = query.body.as_ref() else {
            panic!("outer SELECT");
        };
        let Some(ast::Relation::Aliased(alias)) = &outer.from else {
            panic!("source alias");
        };
        let ast::Relation::TableSubquery(node) = alias.relation.as_ref() else {
            panic!("derived source");
        };
        let subquery = &node.query;
        assert_eq!(
            subquery.as_ref(),
            &source,
            "the original source and its positions are retained"
        );
        let ast::SetExpr::Select(original) = source.body.as_ref() else {
            panic!("source SELECT");
        };
        let ast::SelectItem::SingleColumn(single_column) = &outer.projection[0] else {
            panic!("target source reference");
        };
        let Some(_) = &single_column.alias else {
            panic!("target source reference");
        };
        let expr = &single_column.expression;

        assert_eq!(expr.span(), original.projection[1].span());
    }

    #[test]
    fn append_source_to_query_from_query_omitted_complex_columns_parse() {
        let target_columns = vec![
            test_column("k1", DataType::Int64, None),
            test_column(
                "c_map",
                test_map_type(DataType::Int32, DataType::Int32),
                None,
            ),
            test_column(
                "c_struct",
                test_struct_type(vec![("k1", DataType::Int32), ("k2", DataType::Int32)]),
                None,
            ),
        ];
        let source = parse_query("SELECT idx FROM row_util ORDER BY idx LIMIT 1000");

        let query = append_source_to_query_for_write(
            &source,
            &["k1".to_string()],
            &target_columns,
            &target_columns,
        )
        .expect("append source query");
        let ast::SetExpr::Select(outer) = query.body.as_ref() else {
            panic!("outer SELECT");
        };
        for item in &outer.projection[1..] {
            let ast::SelectItem::SingleColumn(single_column) = item else {
                panic!("target source expression");
            };
            let Some(_) = &single_column.alias else {
                panic!("target source expression");
            };
            let expr = &single_column.expression;

            assert!(
                matches!(
                    expr,
                    ast::Expr::Literal(ast::Literal {
                        kind: ast::LiteralKind::Null,
                        ..
                    })
                ),
                "omitted complex NULL waits for full typed target context"
            );
        }
    }
    #[test]
    fn write_projection_keeps_singleton_struct_default_and_quoted_source_identity() {
        let target_columns = vec![
            test_column("id", DataType::Int64, None),
            test_column(
                "s",
                test_struct_type(vec![("only", DataType::Int64)]),
                Some(ColumnDefault::Struct(vec![(
                    "only".into(),
                    ColumnDefault::Int64(7),
                )])),
            ),
        ];
        let source = parse_query("SELECT idx FROM row_util");
        let query = wrap_insert_query_with_write_projection(
            &source,
            &["id".into()],
            &target_columns,
            &target_columns,
        )
        .unwrap();
        let ast::SetExpr::Select(select) = query.body.as_ref() else {
            panic!("outer SELECT");
        };
        let ast::SelectItem::SingleColumn(single_column) = &select.projection[0] else {
            panic!("source column reference");
        };
        let Some(alias) = &single_column.alias else {
            panic!("source column reference");
        };
        let ast::Expr::Dereference(reference) = &single_column.expression else {
            panic!("source column reference");
        };

        assert!(alias.quoted);
        assert!(reference.field.as_ref().unwrap().quoted);
        assert!(
            matches!(&reference.base, ast::Expr::Identifier(qualifier) if qualifier.quoted && qualifier.value == "__nr_insert_src")
        );
        assert_eq!(reference.span, insert_source_expression_span(&source, 0));
        let ast::SelectItem::SingleColumn(single_column) = &select.projection[1] else {
            panic!("default projection");
        };
        let Some(alias) = &single_column.alias else {
            panic!("default projection");
        };
        let expr = &single_column.expression;

        assert!(alias.quoted);
        assert!(matches!(expr, ast::Expr::Row(row) if row.fields.len() == 1));
        assert_eq!(
            novarocks_sql::literal::expr_to_literal(expr).unwrap(),
            novarocks_sql::semantic::Literal::Struct(vec![novarocks_sql::semantic::Literal::Int(
                7
            )])
        );
        let Some(ast::Relation::Aliased(alias)) = &select.from else {
            panic!("source alias");
        };
        let ast::Relation::TableSubquery(node) = alias.relation.as_ref() else {
            panic!("source query");
        };
        let subquery = &node.query;
        assert_eq!(subquery.as_ref(), &source);
    }
}

#[cfg(test)]
mod connector_admission_before_shaping_tests {
    use super::*;
    use novarocks_connector_api::connector::{
        ConnectorWrite, ConnectorWriteControl, ConnectorWritePreparationOutcome,
        ConnectorWritePreparationRequest,
    };
    use novarocks_connector_types::{
        ConnectorError, ConnectorErrorKind, LocalConnectorBindingEpoch, LocalConnectorBindingKey,
    };
    use std::sync::atomic::{AtomicUsize, Ordering};
    struct Control {
        key: LocalConnectorBindingKey,
        calls: AtomicUsize,
        failure: Option<ConnectorErrorKind>,
        domain: novarocks_scalar_types::ValueLogicalType,
    }
    impl ConnectorWriteControl for Control {
        fn binding_key(&self) -> &LocalConnectorBindingKey {
            &self.key
        }
        fn prepare_write(
            &self,
            request: ConnectorWritePreparationRequest,
        ) -> Result<ConnectorWritePreparationOutcome, ConnectorError> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            let ConnectorWriteInputRequest::Data { fields } = request.input else {
                panic!("data admission")
            };
            assert_eq!(fields.len(), 1);
            assert_eq!(
                fields[0].execution_type().unwrap().logical_type(),
                self.domain
            );
            if let Some(kind) = self.failure {
                return Err(ConnectorError::new(kind, "original connector refusal"));
            }
            Ok(ConnectorWritePreparationOutcome::Denied(
                ConnectorError::new(
                    ConnectorErrorKind::Unsupported,
                    match self.domain {
                        novarocks_scalar_types::ValueLogicalType::Variant => {
                            "Iceberg Variant writes are not supported yet: table ice.db.t, column key"
                        }
                        _ => "Iceberg uuid writes are not supported",
                    },
                ),
            ))
        }
    }
    fn run(failure: Option<ConnectorErrorKind>) -> (String, Arc<Control>) {
        run_with_domain(
            arrow::datatypes::DataType::FixedSizeBinary(16),
            novarocks_scalar_types::ValueLogicalType::Uuid,
            failure,
        )
    }

    fn run_with_domain(
        carrier: arrow::datatypes::DataType,
        domain: novarocks_scalar_types::ValueLogicalType,
        failure: Option<ConnectorErrorKind>,
    ) -> (String, Arc<Control>) {
        let value =
            novarocks_scalar_types::FunctionValueType::try_with_logical_type(carrier, true, domain)
                .unwrap();
        let metadata =
            super::tests::write_metadata(vec![value.try_to_field("key").unwrap()], vec![value]);
        run_with_metadata(metadata, domain, failure)
    }

    fn run_with_metadata(
        metadata: novarocks_connector_api::connector::ConnectorTableMetadata,
        domain: novarocks_scalar_types::ValueLogicalType,
        failure: Option<ConnectorErrorKind>,
    ) -> (String, Arc<Control>) {
        let columns = insert_columns_from_connector_metadata(&metadata, &HashMap::new()).unwrap();
        // One declared target field cannot consume two source cells.
        // Connector admission must retain precedence over this actual failure.
        let source = super::tests::parse_query("VALUES (NULL, NULL)");
        assert!(
            append_source_to_query_for_write(&source, &[], &columns, &columns)
                .unwrap_err()
                .contains("insert column count mismatch: expected 1 values for column list, got 2")
        );
        let resolved = ResolvedTable { columns };
        let control = Arc::new(Control {
            key: LocalConnectorBindingKey {
                catalog_name: metadata.table.owner().clone(),
                incarnation: LocalConnectorBindingEpoch::from_bytes([1; 16]),
            },
            calls: AtomicUsize::new(0),
            failure,
            domain,
        });
        let lease = ConnectorWrite::new_with_control_runtime_id(
            novarocks_connector_types::testkit::connector_control_runtime_id(),
            control.key.clone(),
            control.clone(),
            || {},
        )
        .unwrap();
        let stop = novarocks_resource_api::stop::StopSource::default();
        let context = novarocks_connector_api::connector::ConnectorRequestContext::try_new(
            std::time::Instant::now() + std::time::Duration::from_secs(60),
            stop.view(),
            novarocks_connector_types::testkit::statement_operation_identity(),
        )
        .unwrap();
        let error = build_iceberg_write_plan(
            &lease,
            "main",
            ConnectorWriteIntent::Append,
            &context,
            &resolved,
            &[],
            &source,
            &metadata,
        );
        let error = match error {
            Err(error) => error,
            Ok(_) => panic!("connector refusal must precede source shaping"),
        };
        (error, control)
    }
    #[test]
    fn connector_uuid_denial_precedes_source_shape_validation_without_starting_a_session() {
        let (error, control) = run(None);
        assert!(error.contains("Iceberg uuid writes are not supported"));
        assert!(!error.contains("UUID has no SQL DDL type spelling"));
        assert_eq!(control.calls.load(Ordering::SeqCst), 1);
    }
    #[test]
    fn connector_variant_denial_precedes_source_shape_validation() {
        let (error, control) = run_with_domain(
            arrow::datatypes::DataType::LargeBinary,
            novarocks_scalar_types::ValueLogicalType::Variant,
            None,
        );
        assert!(
            error.contains(
                "Iceberg Variant writes are not supported yet: table ice.db.t, column key"
            )
        );
        assert_eq!(control.calls.load(Ordering::SeqCst), 1);
    }
    #[test]
    fn connector_resource_and_control_refusals_are_not_replaced_by_sql_shaping() {
        for kind in [
            ConnectorErrorKind::ResourceExhausted,
            ConnectorErrorKind::Cancelled,
            ConnectorErrorKind::DeadlineExceeded,
        ] {
            let (error, control) = run(Some(kind));
            assert_eq!(
                error,
                ConnectorError::new(kind, "original connector refusal").to_string()
            );
            assert_eq!(control.calls.load(Ordering::SeqCst), 1);
        }
    }

    struct AsyncAdmissionMetadata {
        owner: novarocks_connector_types::CatalogName,
        release: tokio::sync::Notify,
        observed: AtomicUsize,
        created: AtomicUsize,
        value: novarocks_scalar_types::FunctionValueType,
    }
    impl novarocks_connector_api::connector::ConnectorMetadata for AsyncAdmissionMetadata {
        fn catalog_name(&self) -> &novarocks_connector_types::CatalogName {
            &self.owner
        }
        fn namespace_exists(
            &self,
            _: novarocks_connector_api::connector::ConnectorNamespaceRequest,
        ) -> Result<bool, ConnectorError> {
            unreachable!("write target load does not probe a namespace")
        }
        fn table_exists(
            &self,
            _: novarocks_connector_api::connector::ConnectorTableRequest,
        ) -> Result<bool, ConnectorError> {
            unreachable!("write target load does not probe table existence")
        }
        fn list_tables(
            &self,
            _: novarocks_connector_api::connector::ConnectorListTablesRequest,
        ) -> Result<Vec<novarocks_connector_types::ConnectorTableIdentity>, ConnectorError>
        {
            unreachable!("write target load does not list tables")
        }
        fn load_table(
            &self,
            _: novarocks_connector_api::connector::ConnectorTableRequest,
            _: &mut novarocks_connector_api::connector::read_stack::ConnectorReadSchemaCreation<'_>,
        ) -> Result<
            novarocks_connector_api::connector::ConnectorTableMetadata,
            novarocks_connector_types::PureConnectorCompileError<ConnectorError>,
        > {
            panic!("async INSERT must not call the synchronous joining table load")
        }
        fn prepare_table(
            &self,
            request: novarocks_connector_api::connector::ConnectorTableRequest,
        ) -> novarocks_connector_api::connector::ConnectorTablePreparationFuture<'_> {
            Box::pin(async move {
                assert_eq!(request.table.catalog_name, self.owner);
                assert_eq!(
                    request.resolution,
                    novarocks_connector_api::connector::ConnectorTableResolution::StrictBaseTable
                );
                self.observed.fetch_add(1, Ordering::SeqCst);
                self.release.notified().await;
                Ok(
                    novarocks_connector_api::connector::ConnectorTablePreparation::new(
                        self.owner.clone(),
                        request.table,
                    ),
                )
            })
        }
        fn create_prepared_table(
            &self,
            preparation: novarocks_connector_api::connector::ConnectorTablePreparation,
            creation: &mut novarocks_connector_api::connector::read_stack::ConnectorReadSchemaCreation<'_>,
        ) -> Result<
            novarocks_connector_api::connector::ConnectorTableMetadata,
            novarocks_connector_types::PureConnectorCompileError<ConnectorError>,
        > {
            let identity = preparation
                .into_facts::<novarocks_connector_types::ConnectorTableIdentity>(&self.owner)?;
            self.created.fetch_add(1, Ordering::SeqCst);
            crate::connector::schema_creation::declared_test_metadata_with_creation(
                novarocks_connector_api::connector::ConnectorTableMetadataHeader {
                    identity,
                    planning_facts: novarocks_connector_types::ConnectorTablePlanningFacts::empty(),
                    definition_facts:
                        novarocks_connector_types::ConnectorTableDefinitionFacts::empty(),
                    version: None,
                    statistics_data_version: None,
                    table: novarocks_connector_types::ConnectorTableHandle::try_new(
                        self.owner.clone(),
                        bytes::Bytes::from_static(b"target"),
                    )?,
                },
                Arc::new(arrow::datatypes::Schema::new(vec![
                    self.value.try_to_field("key").unwrap(),
                ])),
                vec![self.value.clone()],
                creation,
            )
        }
    }

    #[tokio::test]
    async fn async_target_observation_keeps_connector_admission_before_source_shaping() {
        use futures::FutureExt;
        let connector = AsyncAdmissionMetadata {
            owner: novarocks_connector_types::CatalogName::parse("writer_domain_test").unwrap(),
            release: tokio::sync::Notify::new(),
            observed: AtomicUsize::new(0),
            created: AtomicUsize::new(0),
            value: novarocks_scalar_types::FunctionValueType::try_with_logical_type(
                arrow::datatypes::DataType::FixedSizeBinary(16),
                true,
                novarocks_scalar_types::ValueLogicalType::Uuid,
            )
            .unwrap(),
        };
        let stop = novarocks_resource_api::stop::StopSource::default();
        let context = crate::connector::connector_request_context(stop.view()).unwrap();
        let request = novarocks_connector_api::connector::ConnectorTableRequest {
            table: novarocks_connector_types::ConnectorTableIdentity {
                catalog_name: connector.owner.clone(),
                namespace: Arc::from("db"),
                table: Arc::from("target"),
            },
            resolution:
                novarocks_connector_api::connector::ConnectorTableResolution::StrictBaseTable,
            context,
        };
        let load =
            crate::connector::schema_creation::load_coordinator_table_async(&connector, request);
        tokio::pin!(load);
        assert!(load.as_mut().now_or_never().is_none());
        assert_eq!(connector.observed.load(Ordering::SeqCst), 1);
        assert_eq!(connector.created.load(Ordering::SeqCst), 0);
        connector.release.notify_one();
        let metadata = load.await.unwrap();
        assert_eq!(connector.created.load(Ordering::SeqCst), 1);
        // The original source has a real width mismatch. The same Connector
        // author must reject the write before that shape validation runs.
        let (error, control) = run_with_metadata(
            metadata,
            novarocks_scalar_types::ValueLogicalType::Uuid,
            None,
        );
        assert!(error.contains("Iceberg uuid writes are not supported"));
        assert!(!error.contains("UUID has no SQL DDL type spelling"));
        assert_eq!(control.calls.load(Ordering::SeqCst), 1);
    }
}
