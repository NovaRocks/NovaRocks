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

//! Explain a DELETE using its original read proof without opening a write session.
use crate::{
    actions::dml_result,
    execution::delete::{self, DeletePath, OwnedDeleteStatement},
    kernel::DmlExecutionKernel,
};
use novarocks_execution_types::query_options::QueryOptions;
use novarocks_query::{
    api::StatementBackendHealthFailure,
    command_result::{internal_error, routed_execution_service_error},
    service::{
        compiler::{ExplainInput, ExplainPreparationPorts, PreparedAsyncExplain},
        explain_action::{
            ExplainActionAdmission, ExplainActionSources, PreparedExplain, build_scoped_explain,
        },
        routed_compiler_failure,
    },
    session_control::GovernedStatementAction,
    session_error::{QueryServiceError, QueryServiceErrorKind},
};
use std::sync::Arc;
/// A read-only projection of the DELETE path already proved in the original
/// statement. Row-level input is the ordinary rendered matching read.
pub enum DeleteExplainPlan<'a> {
    Empty,
    Metadata {
        target: &'a novarocks_catalog::resolver::ResolvedTableTarget,
        snapshot_id: Option<i64>,
        constrained_columns: &'a [String],
    },
    RowLevel {
        target: &'a novarocks_catalog::resolver::ResolvedTableTarget,
        snapshot_id: Option<i64>,
        strategy: novarocks_connector_api::connector::ConnectorRowMutationStrategy,
        matching_read: Vec<String>,
    },
}

pub fn render_delete_plan(plan: DeleteExplainPlan<'_>) -> Result<Vec<String>, QueryServiceError> {
    use novarocks_connector_api::connector::ConnectorRowMutationStrategy;

    let layout = "    Layout: [rows:bigint]".to_owned();
    match plan {
        DeleteExplainPlan::Empty => Ok(vec![
            "Values (0 rows)".to_owned(),
            layout,
            "    (bigint '0')".to_owned(),
        ]),
        DeleteExplainPlan::Metadata {
            target,
            snapshot_id,
            constrained_columns,
        } => {
            if snapshot_id.is_none() && !constrained_columns.is_empty() {
                return Err(internal_error(
                    "Filtered TableDelete has no original snapshot",
                ));
            }
            let target = delete_target_label(target, snapshot_id);
            let condition = if constrained_columns.is_empty() {
                String::new()
            } else {
                let columns = constrained_columns
                    .iter()
                    .map(|column| delete_explain_identifier(column))
                    .collect::<Vec<_>>()
                    .join(", ");
                format!(" constraint on [{columns}]")
            };
            Ok(vec![
                format!("TableDelete[target = {target}{condition}]"),
                layout,
            ])
        }
        DeleteExplainPlan::RowLevel {
            target,
            snapshot_id,
            strategy,
            matching_read,
        } => {
            let format = match strategy {
                ConnectorRowMutationStrategy::DeletionVector => "DeletionVector",
                ConnectorRowMutationStrategy::PositionDelete => "PositionDelete",
                other => {
                    return Err(internal_error(format!(
                        "Cannot explain DELETE strategy {other:?}"
                    )));
                }
            };
            if matching_read.is_empty() {
                return Err(internal_error("Row-level DELETE has no matching read plan"));
            }
            let target = delete_target_label(target, snapshot_id);
            let mut lines = Vec::with_capacity(matching_read.len() + 2);
            lines.push(format!(
                "RowLevelDelete[target = {target}, format = {format}]"
            ));
            lines.push(layout);
            lines.extend(matching_read);
            Ok(lines)
        }
    }
}

fn delete_target_label(
    target: &novarocks_catalog::resolver::ResolvedTableTarget,
    snapshot_id: Option<i64>,
) -> String {
    use std::fmt::Write;
    let mut label = format!(
        "{}:{}.{}",
        delete_explain_identifier(&target.catalog),
        delete_explain_identifier(&target.namespace),
        delete_explain_identifier(&target.table),
    );
    if let Some(snapshot_id) = snapshot_id {
        write!(&mut label, "@{snapshot_id}").expect("write to a String");
    }
    label
}

fn delete_explain_identifier(value: &str) -> String {
    let name = novarocks_sql_parser::build::object_name(vec![
        novarocks_sql_parser::build::ident_from_catalog(value),
    ])
    .expect("one identifier forms a name");
    novarocks_sql_parser::printer::print_object_name(&name)
}

#[cfg(test)]
pub fn explain_lines_result(
    lines: Vec<String>,
) -> Result<novarocks_query::api::QueryResult, QueryServiceError> {
    novarocks_query::api::build_string_query_result("Explain String", lines).map_err(internal_error)
}

struct DeleteExplainPreparation {
    kernel: DmlExecutionKernel,
    target: novarocks_catalog::resolver::ResolvedTableTarget,
    planning: novarocks_connector_api::connector::ConnectorControlPlanningPin,
    input: DeleteExplainStatementInput,
    prefix: Arc<crate::planning::WriteSource>,
    sources: ExplainActionSources,
}

/// Original Root and matching-read inputs for a read-only DELETE explanation.
pub struct DeleteExplainStatementInput {
    pub statement: OwnedDeleteStatement,
    pub sql: Arc<str>,
    pub context: novarocks_query::admitted_query_context::RequestContext,
    pub command: novarocks_query::api::CommandContext,
    pub query_options: QueryOptions,
    pub detail: novarocks_query::sql::session::ExplainDetail,
    pub timing: Option<novarocks_query::session_control::ClientQueryTiming>,
    pub environment: novarocks_query::service::query_session_action::QueryActionEnvironment,
    pub family: novarocks_result_types::ClientPresentationFamily,
    #[cfg(novarocks_dev_controls)]
    pub observation: Option<novarocks_query::preparation_diagnostics::StatementObservationHandle>,
}

pub fn prepare_delete_explain(
    kernel: DmlExecutionKernel,
    input: DeleteExplainStatementInput,
) -> Result<Box<dyn GovernedStatementAction>, QueryServiceError> {
    let (target, _) = delete::resolve_target(
        &kernel,
        &input.statement,
        input.context.session().current_catalog(),
        input.context.session().current_database(),
    )
    .map_err(|error| error.into_service())?;
    let planning = novarocks_catalog::connector::acquire_metadata_planning_pin(
        kernel.connector_control().as_ref(),
        &target.catalog,
    )
    .map_err(|error| {
        let error = novarocks_catalog::resolver::TargetResolutionError::from(error);
        error.into_service()
    })?;
    let prefix = kernel.source();
    let admission = ExplainActionAdmission {
        scope: input.command.scope().clone(),
        cancellation: input.context.execution().cancellation().clone(),
        family: input.family,
        planning_cpu: None,
        prefix: Some(prefix.clone()),
        preparation_bytes: std::mem::size_of::<DeleteExplainPreparation>(),
        #[cfg(novarocks_dev_controls)]
        observation: input.observation.clone(),
    };
    let environment = input.environment.clone();
    build_scoped_explain(&environment, admission, move |sources| {
        Box::pin(make_delete_explain_preparation(DeleteExplainPreparation {
            kernel,
            target,
            planning,
            input,
            prefix,
            sources,
        }))
    })
}

async fn make_delete_explain_preparation(
    preparation: DeleteExplainPreparation,
) -> Result<Result<PreparedExplain, QueryServiceError>, StatementBackendHealthFailure> {
    let DeleteExplainPreparation {
        kernel,
        target,
        planning,
        input,
        prefix,
        sources,
    } = preparation;
    let statement = match input.statement {
        OwnedDeleteStatement::Predicate(statement) => statement,
        #[cfg(novarocks_dev_controls)]
        OwnedDeleteStatement::TrinoEquality { .. } => {
            return Ok(Err(internal_error("EXPLAIN expected a SQL DELETE")));
        }
    };
    let reference = if statement.target.branch_is_explicit() {
        match statement.target.table_and_reference() {
            Ok((_, reference)) => Some(reference.to_owned()),
            Err(error) => return Ok(Err(internal_error(error))),
        }
    } else {
        None
    };
    let connector = input
        .command
        .connector_context()
        .clone()
        .with_io_admission(sources.io.clone())
        .with_original_table_preparation_reuse();
    let proved = delete::select_delete_path(
        &kernel,
        &target,
        planning,
        &statement,
        &input.context,
        &connector,
        prefix.as_ref(),
    )
    .await;
    prefix.close().await?;
    let (original, decision) = match proved {
        Ok(proved) => proved,
        Err(error) => {
            return Ok(Err(routed_execution_service_error(
                dml_result::<()>(Err(error.into_dml_error(Some(&input.sql)))).unwrap_err(),
            )));
        }
    };
    let rendered = match decision.path {
        DeletePath::Empty => render_delete_plan(DeleteExplainPlan::Empty),
        DeletePath::Metadata { .. } => render_delete_plan(DeleteExplainPlan::Metadata {
            target: &target,
            snapshot_id: decision.snapshot_id,
            constrained_columns: &decision.constrained_columns,
        }),
        DeletePath::RowLevel(policies) => {
            let (snapshot_id, strategy) = if let Some(reference) = &reference {
                match crate::target_facts::observe_delete_target_on_ref(
                    kernel.connector_control_host(),
                    &original,
                    &connector,
                    Some(reference),
                ) {
                    Ok(Some(facts)) => (facts.snapshot_id, facts.row_delete_strategy),
                    Ok(None) => {
                        return Ok(Err(internal_error(
                            "DELETE branch has no original read facts",
                        )));
                    }
                    Err(error) => {
                        let projected = match error.into_original_cause() {
                            Ok(cause) => QueryServiceError::from_failure_cause(cause),
                            Err(error) => internal_error(error.to_string()),
                        };
                        return Ok(Err(projected));
                    }
                }
            } else {
                (decision.snapshot_id, decision.row_delete_strategy)
            };
            let Some(strategy) = strategy else {
                return Ok(Err(QueryServiceError::new(
                    QueryServiceErrorKind::Unsupported,
                    "Iceberg table format does not support row-level DELETE",
                )));
            };
            let prepared = (|| {
                let query = delete::absorption::predicate_query(
                    &target,
                    statement.selection.map(Arc::unwrap_or_clone),
                )
                .map_err(internal_error)?;
                let overlay = delete::absorption::original_target_explain_overlay(
                    &target,
                    &original,
                    reference.clone(),
                )
                .map_err(internal_error)?
                .with_mutation_target(&target.table, reference)
                .with_target_policies(policies);
                let planning_context =
                    novarocks_connector_api::connector::ConnectorPlanningContext::try_from_request(
                        connector,
                    )
                    .map_err(|error| internal_error(error.to_string()))?;
                Ok::<_, QueryServiceError>((query, overlay, planning_context))
            })();
            let (query, overlay, planning_context) = match prepared {
                Ok(value) => value,
                Err(error) => return Ok(Err(error)),
            };
            let matching = input
                .environment
                .compiler
                .prepare_explain_async(
                    ExplainInput::plan(Box::new(query)),
                    input.detail,
                    &input.context,
                    Some(input.query_options),
                    input.command.scope(),
                    ExplainPreparationPorts {
                        connector: &sources.connector,
                        cpu: &sources.cpu,
                        io: sources.io,
                        timing: input.timing,
                        query_local_overlays: vec![overlay],
                        original_context: Some(planning_context),
                    },
                )
                .await?;
            let matching_read = match matching {
                Ok(PreparedAsyncExplain::Lines(lines)) => lines,
                Ok(
                    PreparedAsyncExplain::Profile(_)
                    | PreparedAsyncExplain::Valid
                    | PreparedAsyncExplain::LogicalJson(_)
                    | PreparedAsyncExplain::Json(_),
                ) => {
                    return Ok(Err(internal_error("EXPLAIN DELETE expected a text plan")));
                }
                Err(error) => {
                    return Ok(Err(routed_execution_service_error(
                        routed_compiler_failure(error, &input.sql),
                    )));
                }
            };
            render_delete_plan(DeleteExplainPlan::RowLevel {
                target: &target,
                snapshot_id,
                strategy,
                matching_read,
            })
        }
    };
    Ok(rendered.map(|lines| PreparedExplain {
        value: PreparedAsyncExplain::Lines(lines),
    }))
}

#[cfg(test)]
mod delete_explain_tests {
    use super::*;
    use novarocks_catalog::resolver::ResolvedTableTarget;
    use novarocks_connector_api::connector::ConnectorRowMutationStrategy;
    use novarocks_connector_types::ConnectorName;

    fn target() -> ResolvedTableTarget {
        ResolvedTableTarget {
            connector_name: ConnectorName::parse("iceberg").unwrap(),
            catalog: "lake".into(),
            namespace: "schema.with.dot".into(),
            table: "source_table".into(),
        }
    }

    #[test]
    fn explain_delete_displays_the_original_metadata_target_and_layout() {
        let target = target();
        let lines = render_delete_plan(DeleteExplainPlan::Metadata {
            target: &target,
            snapshot_id: Some(57),
            constrained_columns: &["p".into(), "Part Id".into()],
        })
        .unwrap();
        assert_eq!(
            lines,
            [
                r#"TableDelete[target = lake:"schema.with.dot".source_table@57 constraint on [p, "Part Id"]]"#,
                "    Layout: [rows:bigint]",
            ]
        );
        let all_rows = render_delete_plan(DeleteExplainPlan::Metadata {
            target: &target,
            snapshot_id: None,
            constrained_columns: &[],
        })
        .unwrap();
        assert_eq!(
            all_rows[0],
            r#"TableDelete[target = lake:"schema.with.dot".source_table]"#
        );
        let result = explain_lines_result(lines).unwrap();
        assert_eq!(result.row_count(), 2);
        assert_eq!(result.columns[0].name(), "Explain String");
    }

    #[test]
    fn explain_delete_zero_path_displays_the_completed_zero_value() {
        assert_eq!(
            render_delete_plan(DeleteExplainPlan::Empty).unwrap(),
            [
                "Values (0 rows)",
                "    Layout: [rows:bigint]",
                "    (bigint '0')",
            ]
        );
    }

    #[test]
    fn explain_delete_preserves_the_read_plan_and_connector_format() {
        let target = target();
        let read = vec!["SCAN t".to_owned(), "  Filter: data > 5".to_owned()];
        for (strategy, label) in [
            (
                ConnectorRowMutationStrategy::DeletionVector,
                "DeletionVector",
            ),
            (
                ConnectorRowMutationStrategy::PositionDelete,
                "PositionDelete",
            ),
        ] {
            let lines = render_delete_plan(DeleteExplainPlan::RowLevel {
                target: &target,
                snapshot_id: Some(57),
                strategy,
                matching_read: read.clone(),
            })
            .unwrap();
            assert_eq!(
                lines[0],
                format!(
                    r#"RowLevelDelete[target = lake:"schema.with.dot".source_table@57, format = {label}]"#
                )
            );
            assert_eq!(lines[2..], read);
        }
    }
}
