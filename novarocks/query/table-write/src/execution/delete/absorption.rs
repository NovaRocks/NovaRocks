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

//! Metadata DELETE admission on the original table observation.

use std::sync::Arc;

use novarocks_connector_api::connector::read_stack::ConnectorDeleteConditionOutcome;
use novarocks_connector_api::connector::{
    ConnectorControlPlanningPin, ConnectorProcessLocalPayload, ConnectorRequestContext,
    ConnectorRowMutationStrategy,
};
use novarocks_connector_types::ConnectorDeleteCondition;
use novarocks_query::admitted_query_context::RequestContext;
use novarocks_sql::compiler::{
    DeleteAbsorption, RootDistributionRequirement, SqlCompileIntent, SqlQueryRootUse,
    SqlSessionContext,
};
use novarocks_sql_parser::{ast, build};

use crate::dml::error::DmlExecutionError;
use crate::kernel::DmlExecutionKernel;
use crate::planning::WriteBindings;
use crate::planning::{WriteScope, WriteSource};
use crate::target_facts as connector_read_facts;
use crate::write_target::ConnectorWriteTargetBinding;
use novarocks_catalog::query_catalog::connector_table_materialization_from_metadata;
use novarocks_catalog::query_materializer::{
    QueryLocalTableOverlay, connector_query_binding_from_materialization,
};
use novarocks_catalog::resolver::ResolvedTableTarget;
use novarocks_query::preparation::bindings::{QueryTableBindingAdmission, QueryTableBindingKey};
use novarocks_query::preparation::request::connector_session;

pub enum DeletePath {
    Empty,
    Metadata {
        condition: ConnectorDeleteCondition,
        payload: Option<ConnectorProcessLocalPayload>,
    },
    RowLevel(novarocks_sql::compiler::RelationPolicyFacts),
}

pub struct DeleteDecision {
    pub path: DeletePath,
    pub snapshot_id: Option<i64>,
    pub row_delete_strategy: Option<ConnectorRowMutationStrategy>,
    pub constrained_columns: Vec<String>,
}

impl DeletePath {
    fn all_rows() -> Self {
        Self::Metadata {
            condition: ConnectorDeleteCondition::AllRows,
            payload: None,
        }
    }
}

pub async fn select_delete_path(
    state: &DmlExecutionKernel,
    target: &ResolvedTableTarget,
    planning: ConnectorControlPlanningPin,
    statement: &super::PreparedPredicateDelete,
    context: &RequestContext,
    connector: &ConnectorRequestContext,
    facts: &WriteSource,
) -> Result<(ConnectorWriteTargetBinding, DeleteDecision), DmlExecutionError> {
    let original =
        super::standard::load_delete_target(state.protection(), target, planning, connector)
            .await?;
    let decision = prove_delete_path(
        state, target, &original, statement, context, connector, facts,
    )
    .await?;
    if matches!(
        decision.path,
        DeletePath::Metadata {
            condition: ConnectorDeleteCondition::AllRows,
            ..
        }
    ) && connector_read_facts::partition_filter_required(
        context.execution().session_property_inputs(),
        original.planning_pin(),
        &target.namespace,
    )
    .map_err(|error| project_connector_error(error.into()))?
    {
        original
            .metadata()
            .validate_unfiltered_scan()
            .map_err(|error| project_connector_error(error.into()))?;
    }
    Ok((original, decision))
}

// Design: ADR-0420 (docs/adr/ADR-0420-apply-row-filters-and-column-masks-at-relation-boundaries.md)
async fn prove_delete_path(
    state: &DmlExecutionKernel,
    target: &ResolvedTableTarget,
    original: &ConnectorWriteTargetBinding,
    statement: &super::PreparedPredicateDelete,
    context: &RequestContext,
    connector: &ConnectorRequestContext,
    facts: &WriteSource,
) -> Result<DeleteDecision, DmlExecutionError> {
    let policies = super::super::target_policy::select(
        state,
        target,
        original,
        context.execution(),
        connector,
        super::super::target_policy::Operation::Delete,
    )
    .await?;
    let observation = connector_read_facts::observe_delete_target(
        state.connector_control_host(),
        original,
        connector,
    )
    .map_err(project_connector_error)?
    .ok_or_else(|| "Iceberg DELETE target has no original observation".to_owned())?;
    let mut decision = DeleteDecision {
        path: DeletePath::RowLevel(Default::default()),
        snapshot_id: observation.snapshot_id,
        row_delete_strategy: observation.row_delete_strategy,
        constrained_columns: Vec::new(),
    };
    if !policies.filters.is_empty() {
        decision.path = DeletePath::RowLevel(policies);
        return Ok(decision);
    }
    let Some(predicate) = statement.selection.as_ref() else {
        decision.path = DeletePath::all_rows();
        return Ok(decision);
    };

    if statement.target.branch_is_explicit() {
        return Ok(decision);
    }
    let (probe, bindings) = command_predicate(
        state, target, original, predicate, policies, context, connector, facts,
    )
    .await?;
    let execution = context.execution();
    let session = connector_session(connector)?;
    let planning = async {
        if decision.snapshot_id.is_none() {
            decision.path = DeletePath::Empty;
            return Ok(decision);
        }
        decision.path = match probe {
            DeleteAbsorption::Empty => DeletePath::Empty,
            DeleteAbsorption::AllRows => DeletePath::all_rows(),
            DeleteAbsorption::RowLevel => DeletePath::RowLevel(Default::default()),
            DeleteAbsorption::Filter(need) => {
                let answer = connector_read_facts::probe_delete_filter(
                    &need,
                    state.connector_control_host().as_ref(),
                    bindings.as_ref(),
                    connector,
                    original.metadata(),
                    &session,
                )
                .await
                .map_err(project_connector_error)?;
                match answer {
                    ConnectorDeleteConditionOutcome::Empty => DeletePath::Empty,
                    ConnectorDeleteConditionOutcome::Condition { payload, digest } => {
                        for ordinal in need.filter().summary().columns() {
                            let column = need.columns().get(*ordinal as usize).ok_or(
                                "DELETE proof names a column outside the original projection",
                            )?;
                            decision.constrained_columns.push(column.name().to_owned());
                        }
                        DeletePath::Metadata {
                            condition: ConnectorDeleteCondition::SealedPredicate { digest },
                            payload: Some(payload),
                        }
                    }
                    ConnectorDeleteConditionOutcome::Refused { .. } => {
                        DeletePath::RowLevel(Default::default())
                    }
                }
            }
        };
        Ok(decision)
    };
    execution
        .cancellation()
        .within_planning_limit(planning, DmlExecutionError::from_compile)
        .await
}

pub fn original_target_overlay(
    target: &ResolvedTableTarget,
    original: &ConnectorWriteTargetBinding,
) -> Result<QueryLocalTableOverlay, String> {
    original_target_overlay_with_read(target, original, None)
}

pub fn original_target_explain_overlay(
    target: &ResolvedTableTarget,
    original: &ConnectorWriteTargetBinding,
    reference: Option<String>,
) -> Result<QueryLocalTableOverlay, String> {
    original_target_overlay_with_read(target, original, Some(reference))
}

fn original_target_overlay_with_read(
    target: &ResolvedTableTarget,
    original: &ConnectorWriteTargetBinding,
    explain_reference: Option<Option<String>>,
) -> Result<QueryLocalTableOverlay, String> {
    let planning = original.planning_pin().clone();
    let materialization = connector_table_materialization_from_metadata(
        original.metadata().clone(),
        planning.clone(),
    )?;
    let identity = target.clone();
    Ok(QueryLocalTableOverlay::for_catalog(
        &target.catalog,
        &target.namespace,
        &target.table,
        QueryTableBindingKey::strict_base(&target.catalog, &target.namespace, &target.table),
        move |id| {
            let mut binding = connector_query_binding_from_materialization(
                materialization.clone(),
                &identity.catalog,
                &identity.namespace,
                &identity.table,
                id,
            )?;
            if let Some(reference) = &explain_reference {
                binding.admission = QueryTableBindingAdmission::OriginalTableObservation(
                    planning.clone(),
                    reference.clone(),
                );
                // The original Current pin cannot describe the named-branch read.
                binding.statistics_pin = None;
            }
            Ok(binding)
        },
    ))
}

pub fn predicate_query(
    target: &ResolvedTableTarget,
    predicate: Option<ast::Expr>,
) -> Result<ast::Query, String> {
    let name = build::object_name(
        [&target.catalog, &target.namespace, &target.table]
            .into_iter()
            .map(|part| build::ident(part, true))
            .collect(),
    )
    .map_err(|error| error.to_string())?;
    let select = build::select(
        vec![build::item(build::integer(1), None)],
        Some(build::table(name, None, None)),
        predicate,
        None,
    )
    .map_err(|error| error.to_string())?;
    Ok(build::query(ast::SetExpr::Select(ast::AstBox::new(select))))
}

fn project_connector_error(error: connector_read_facts::ConnectorReadError) -> DmlExecutionError {
    match error.into_original_cause() {
        Ok(cause) => DmlExecutionError::Compilation(cause),
        Err(error) => error.to_string().into(),
    }
}

pub(crate) async fn command_predicate(
    state: &DmlExecutionKernel,
    target: &ResolvedTableTarget,
    original: &ConnectorWriteTargetBinding,
    predicate: &ast::Expr,
    policies: novarocks_sql::compiler::RelationPolicyFacts,
    context: &RequestContext,
    connector: &ConnectorRequestContext,
    facts: &WriteSource,
) -> Result<(DeleteAbsorption, Arc<WriteBindings>), DmlExecutionError> {
    let execution = context.execution();
    let capacity = execution
        .result_capacity()
        .cloned()
        .ok_or_else(|| "DELETE predicate probe has no original result capacity".to_owned())?;
    let bindings = Arc::new(WriteBindings::try_new()?);
    let overlay = original_target_overlay(target, original)?.with_target_policies(policies);
    let control =
        novarocks_query::preparation::planning::sql_compile_control_from_execution(execution);
    let scope = WriteScope::binding_only(
        execution.view_owners(),
        Arc::clone(&bindings),
        connector.clone(),
        context.session().current_catalog(),
        capacity.scope(),
        capacity.clone(),
    )
    .map_err(|error| error.to_string())?
    .with_query_local_overlays(vec![overlay])
    .with_snapshot_planning_owned(control.clone(), execution.cancellation().clone());
    let session = connector_session(connector)?;
    facts.install(
        scope,
        session.clone(),
        Arc::clone(execution.session_property_inputs()),
    )?;

    let cpu = crate::execution::planning_cpu::WritePlanningCpu::new(state, execution)?;
    let target = target.clone();
    let predicate = predicate.clone();
    let (bound, ()) = cpu
        .bind(
            state,
            execution,
            &bindings,
            facts,
            crate::execution::planning_cpu::WriteSourceCompilation {
                session: SqlSessionContext {
                    sql_semantics: execution.sql_semantics().clone(),
                    current_catalog: context.session().current_catalog().map(str::to_owned),
                    current_database: context.session().current_database().to_owned(),
                    optimizer_settings: execution.optimizer_settings().clone(),
                },
                intent: SqlCompileIntent::IcebergWrite {
                    root_distribution: RootDistributionRequirement::Any,
                },
                root_use: SqlQueryRootUse::Result,
            },
            true,
            move |_| Ok((predicate_query(&target, Some(predicate))?, ())),
            |_, _| Ok(None),
        )
        .await?;
    cpu.publish_references(&bound);
    let planning = async {
        let probe = cpu
            .run("delete_probe", move |control| {
                bound.plan()?.probe_delete_absorption(&control)
            })
            .await?;
        Ok::<_, DmlExecutionError>((probe, bindings))
    };
    execution
        .cancellation()
        .within_planning_limit(planning, DmlExecutionError::from_compile)
        .await
}
