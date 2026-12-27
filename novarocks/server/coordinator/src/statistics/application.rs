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

//! Typed coordinator application contract for unified statistics commands.
//!
//! This module deliberately contains no parser AST or raw-SQL interception.
//! The coordinator owns SQL/connector adaptation and target resolution. The
//! original statement owns capture, computation, publication and actual close.

use novarocks_access_control::{
    CatalogAction, Names, StatementAccess, SystemAccessControl, TableName,
};
use std::fmt;
use std::sync::Arc;

use novarocks_connector_api::connector::{
    ConnectorControlPlanningPin, ConnectorControlRegistry, ConnectorRequestContext,
    ConnectorTableObjectCaptureRequest, ConnectorTableResolution,
};
use novarocks_connector_types::StatisticsDataVersion;
use novarocks_connector_types::{
    CONNECTOR_FIELD_HIDDEN_FROM_SQL, CatalogName, ConnectorError, ConnectorTableIdentity,
    ConnectorTableObjectBindingFailure, ConnectorTableObjectSelector, LakePublicationId,
};
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct StatisticsTableTarget {
    pub catalog: String,
    pub namespace: String,
    pub table: String,
}

/// Column-selection intent retained by the original ANALYZE statement.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum StatisticsColumnIntent {
    /// The attempt expands all SQL-visible columns from its captured schema.
    AllColumns,
    /// Explicit SQL column names supplied by the statement.
    Explicit(Vec<String>),
}

/// The first complete target capture, retained through collection and publication.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct StatisticsTargetCapture {
    pub connector_catalog_name: String,
    pub namespace: String,
    pub table: String,
    pub object_id: Vec<u8>,
    pub binding: StatisticsAttemptBinding,
}

/// Identity and column intent retained by one original ANALYZE statement.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct StatisticsAttemptRequest {
    pub operation_id: LakePublicationId,
    pub connector_catalog_name: String,
    pub namespace: String,
    pub table: String,
    pub object_id: Vec<u8>,
    pub columns: StatisticsColumnIntent,
}

/// The original captured binding, retained with its exact planning generation
/// through collection, publication and actual close.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct StatisticsAttemptBinding {
    pub table: novarocks_connector_types::ConnectorTableHandle,
    pub data_version: StatisticsDataVersion,
    /// All bindable handles, including hidden columns exposed by the connector.
    pub authorization_columns: Names,
    pub sql_columns: Vec<arrow::datatypes::FieldRef>,
}

/// The coordinator captures the original ANALYZE target once.
pub trait StatisticsTargetResolver: Send + Sync {
    fn statement_access(
        &self,
        _context: &ConnectorRequestContext,
    ) -> Result<StatementAccess, StatisticsApplicationError> {
        Err(StatisticsApplicationError::new(
            "statistics target has no statement access control",
        ))
    }
    fn planning_pin(
        &self,
        _target: &StatisticsTableTarget,
    ) -> Result<ConnectorControlPlanningPin, StatisticsApplicationError> {
        Err(StatisticsApplicationError::new(
            "statistics capture has no governed planning pin",
        ))
    }
    fn capture_table_object_async<'a>(
        &'a self,
        _target: &'a StatisticsTableTarget,
        _context: ConnectorRequestContext,
        _lease: &'a ConnectorControlPlanningPin,
        _cpu: Arc<dyn novarocks_connector_api::connector::StatisticsCpuPort>,
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<
                    Output = Result<StatisticsTargetCapture, StatisticsApplicationError>,
                > + Send
                + 'a,
        >,
    > {
        Box::pin(async {
            Err(StatisticsApplicationError::new(
                "statistics capture has no asynchronous source",
            ))
        })
    }
}

pub struct ConnectorStatisticsTargetResolver {
    controls: Arc<dyn ConnectorControlRegistry>,
    policy: Arc<dyn SystemAccessControl>,
}

impl ConnectorStatisticsTargetResolver {
    pub fn new(
        controls: Arc<dyn ConnectorControlRegistry>,
        policy: Arc<dyn SystemAccessControl>,
    ) -> Self {
        Self { controls, policy }
    }
}

impl StatisticsTargetResolver for ConnectorStatisticsTargetResolver {
    fn statement_access(
        &self,
        context: &ConnectorRequestContext,
    ) -> Result<StatementAccess, StatisticsApplicationError> {
        let novarocks_connector_types::OperationIdentity::Statement(subject) = context.identity()
        else {
            return Err(StatisticsApplicationError::new(
                "statistics commands require a statement identity",
            ));
        };
        Ok(StatementAccess {
            subject: subject.clone(),
            policy: self.policy.clone(),
        })
    }
    fn planning_pin(
        &self,
        target: &StatisticsTableTarget,
    ) -> Result<ConnectorControlPlanningPin, StatisticsApplicationError> {
        let id = CatalogName::parse(&target.catalog)
            .map_err(|error| StatisticsApplicationError::new(error.to_string()))?;
        self.controls
            .acquire_current(&id)
            .map_err(StatisticsApplicationError::from_connector_error)
    }
    fn capture_table_object_async<'a>(
        &'a self,
        target: &'a StatisticsTableTarget,
        context: ConnectorRequestContext,
        lease: &'a ConnectorControlPlanningPin,
        cpu: Arc<dyn novarocks_connector_api::connector::StatisticsCpuPort>,
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<
                    Output = Result<StatisticsTargetCapture, StatisticsApplicationError>,
                > + Send
                + 'a,
        >,
    > {
        Box::pin(async move {
            let catalog_name = CatalogName::parse(&target.catalog)
                .map_err(|error| StatisticsApplicationError::new(error.to_string()))?;
            if lease.binding().statistics().is_none() {
                return Err(StatisticsApplicationError::from_connector_error(
                    ConnectorError::new(
                        novarocks_connector_types::ConnectorErrorKind::Unsupported,
                        "connector control generation has no statistics capability",
                    ),
                ));
            }
            let captured = lease
                .binding()
                .metadata()
                .capture_table_object_binding_for_statistics_async(
                    ConnectorTableObjectCaptureRequest {
                        table: ConnectorTableIdentity {
                            catalog_name,
                            namespace: Arc::from(target.namespace.as_str()),
                            table: Arc::from(target.table.as_str()),
                        },
                        resolution: ConnectorTableResolution::StrictBaseTable,
                        selector: ConnectorTableObjectSelector::Current,
                        context: context.clone(),
                    },
                    cpu,
                )
                .await
                .map_err(|error| StatisticsApplicationError::from_target_error(error, target))?;
            lease
                .binding()
                .metadata()
                .admit_table_job(
                    novarocks_connector_api::connector::ConnectorTableJobAdmissionRequest {
                        table: ConnectorTableIdentity {
                            catalog_name: CatalogName::parse(&target.catalog).map_err(|error| {
                                StatisticsApplicationError::new(error.to_string())
                            })?,
                            namespace: Arc::from(target.namespace.as_str()),
                            table: Arc::from(target.table.as_str()),
                        },
                        job: novarocks_connector_api::connector::ConnectorTableJobKind::Statistics,
                        context: context.clone(),
                    },
                )
                .map_err(StatisticsApplicationError::from_connector_error)?;
            Ok(StatisticsTargetCapture {
                connector_catalog_name: captured.metadata.table.owner().as_str().to_string(),
                namespace: target.namespace.clone(),
                table: target.table.clone(),
                object_id: captured.object_id.as_bytes().to_vec(),
                binding: StatisticsAttemptBinding {
                    data_version: captured.metadata.statistics_data_version.clone().ok_or_else(|| StatisticsApplicationError::new("connector metadata did not provide a statistics data-version for captured table"))?,
                    authorization_columns: handle_names(captured.metadata.schema().fields(),captured.metadata.planning_facts.column_facts()),
                    sql_columns: sql_visible_columns(captured.metadata.schema().fields()),
                    table: captured.metadata.table,
                },
            })
        })
    }
}

/// The SQL-visible fields, carrying their types.
///
/// A caller that only validates names takes them off the field. A caller that
/// builds a statistics metric request needs the type: which metrics a column
/// can answer depends on it.
fn sql_visible_columns(fields: &arrow::datatypes::Fields) -> Vec<arrow::datatypes::FieldRef> {
    fields
        .iter()
        .filter(|field| {
            field
                .metadata()
                .get(CONNECTOR_FIELD_HIDDEN_FROM_SQL)
                .is_none_or(|value| !value.eq_ignore_ascii_case("true"))
        })
        .map(Arc::clone)
        .collect()
}

fn handle_names(
    fields: &arrow::datatypes::Fields,
    facts: &[novarocks_connector_types::ConnectorTableColumnPlanningFact],
) -> Names {
    use novarocks_connector_types::{ConnectorTableColumnRole, ConnectorTableColumnVisibility};
    // Mirror connector_table_materialization_from_metadata. A hidden field
    // participates only if its connector role exposes it to name resolution.
    fields
        .iter()
        .enumerate()
        .filter(|(ordinal, _)| {
            facts.get(*ordinal).is_none_or(|fact| {
                fact.visibility() != ConnectorTableColumnVisibility::Hidden
                    || fact.role() == ConnectorTableColumnRole::RowLineageSystem
            })
        })
        .map(|(_, field)| field.name().clone())
        .collect()
}

impl StatisticsTableTarget {
    pub(super) async fn check_analyze(
        &self,
        access: &StatementAccess,
        columns: Names,
    ) -> novarocks_access_control::AccessResult {
        let table = TableName::new(&self.namespace, &self.table);
        access
            .check_select_from_columns(&self.catalog, table.clone(), None, columns)
            .await?;
        access
            .check_catalog(
                &self.catalog,
                CatalogAction::InsertIntoTable {
                    table,
                    branch: None,
                },
            )
            .await
    }

    /// Only an authorized target can enter policy discovery. ANALYZE keeps
    /// its independent whole-table authorization and collection contract.
    pub(super) async fn check_show_stats(
        &self,
        access: &StatementAccess,
        fields: &arrow::datatypes::Fields,
    ) -> novarocks_access_control::AccessResult<bool> {
        let columns = sql_visible_columns(fields)
            .iter()
            .map(|field| field.name().clone())
            .collect();
        access
            .check_select_from_columns(
                &self.catalog,
                TableName::new(&self.namespace, &self.table),
                None,
                columns,
            )
            .await?;
        access.policy.may_supply_policies(&self.catalog)
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum StatisticsApplicationCommand {
    AnalyzeTable {
        target: StatisticsTableTarget,
        columns: StatisticsColumnIntent,
    },
    ShowStats {
        target: StatisticsTableTarget,
    },
}
pub trait StatisticsApplicationPort: Send + Sync {
    fn prepare_analyze(
        &self,
        target: StatisticsTableTarget,
        columns: super::attempt_executor::AnalyzeColumns,
        execution: &novarocks_query::admitted_query_context::QueryExecutionContext,
        context: &ConnectorRequestContext,
    ) -> Result<
        Box<dyn novarocks_query::session_control::GovernedStatementAction>,
        StatisticsApplicationError,
    >;

    fn prepare_statement_action(
        &self,
        command: StatisticsApplicationCommand,
        execution: &novarocks_query::admitted_query_context::QueryExecutionContext,
        context: &ConnectorRequestContext,
        family: novarocks_result_types::ClientPresentationFamily,
    ) -> Result<
        Box<dyn novarocks_query::session_control::GovernedStatementAction>,
        StatisticsApplicationError,
    >;
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct StatisticsApplicationError {
    message: String,
    user_error: Option<novarocks_user_error::UserError>,
    target_binding_failure: Option<ConnectorTableObjectBindingFailure>,
    source: Option<ConnectorError>,
    statistics_failure: Option<super::publication::StatisticsFailure>,
    publication_failure: Option<super::publication::StatisticsPublicationFailure>,
    publication_terminal: Option<novarocks_connector_types::LakePublicationTerminal>,
}

impl StatisticsApplicationError {
    pub fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            user_error: None,
            target_binding_failure: None,
            source: None,
            statistics_failure: None,
            publication_failure: None,
            publication_terminal: None,
        }
    }

    pub(crate) fn from_connector_error(error: ConnectorError) -> Self {
        let target_binding_failure = error.table_object_binding_failure();
        Self {
            message: error.to_string(),
            user_error: None,
            target_binding_failure,
            source: Some(error),
            statistics_failure: None,
            publication_failure: None,
            publication_terminal: None,
        }
    }

    fn from_target_error(error: ConnectorError, target: &StatisticsTableTarget) -> Self {
        let mut projected = Self::from_connector_error(error);
        if projected.source.as_ref().is_some_and(|source| {
            source.kind() == novarocks_connector_types::ConnectorErrorKind::NotFound
        }) {
            projected.user_error = Some(
                novarocks_sql::analyze_error::AnalyzeError::unknown_table(
                    format!(
                        "Table '{}.{}.{}' does not exist",
                        target.catalog, target.namespace, target.table
                    ),
                    novarocks_sql_parser::Span::new(0, 0),
                )
                .to_user_error(None),
            );
        }
        projected
    }

    /// Preserve the original connector fact at synchronous command admission.
    pub(crate) fn into_command_error(self) -> novarocks_query::api::CommandError {
        use novarocks_query::api::{CommandError, CommandErrorKind};
        if let Some(user) = self.user_error {
            return CommandError::from_user_error(user);
        }
        match self.source {
            Some(source) => CommandError::from_failure_cause(
                novarocks_failure_types::SharedFailureCause::new(source),
            ),
            None => CommandError::new(CommandErrorKind::Rejected, self.message),
        }
    }

    pub(crate) fn from_statistics_attempt(
        publication_id: LakePublicationId,
        target: &StatisticsTableTarget,
        result: &Result<
            super::publication::StatisticsPublicationOutcome,
            super::publication::StatisticsAttemptError,
        >,
    ) -> Option<Self> {
        use super::publication::StatisticsPublicationOutcome as O;
        use novarocks_connector_types::{
            LakePublicationDisposition as D, LakePublicationFamily, LakePublicationMarkerHeader,
            LakePublicationNextAction, LakePublicationTarget, LakePublicationTerminal,
        };
        let (failure, publication_failure, disposition) = match result {
            Ok(O::NoOp {
                finalization_failure: None,
                ..
            })
            | Ok(O::KnownCommitted {
                finalization_failure: None,
                ..
            }) => return None,
            Ok(O::NoOp {
                finalization_failure: Some(failure),
                ..
            }) => (None, Some(*failure), None),
            Ok(O::KnownCommitted {
                finalization_failure: Some(failure),
                ..
            }) => (None, Some(*failure), Some(D::KnownCommitted)),
            Ok(O::KnownUncommitted { failure, .. }) => {
                (None, Some(*failure), Some(D::KnownUncommitted))
            }
            Ok(O::CommitUnknown { failure }) => (None, Some(*failure), Some(D::CommitUnknown)),
            Err(error) => (Some(error.failure()), None, None),
        };
        let publication_terminal = disposition.map(|disposition| {
            LakePublicationTerminal::new(
                LakePublicationMarkerHeader::new(publication_id, LakePublicationFamily::Statistics),
                LakePublicationTarget::try_new(
                    target.catalog.clone(),
                    target.namespace.clone(),
                    Some(target.table.clone()),
                    None,
                )
                .expect("captured statistics target"),
                disposition,
                if disposition.do_not_retry() {
                    LakePublicationNextAction::InspectPublishedState
                } else {
                    LakePublicationNextAction::RetryStatement
                },
                None,
            )
        });
        Some(Self {
            message: publication_failure
                .as_ref()
                .map(|failure| failure.public_message())
                .or_else(|| failure.as_ref().map(|f| f.error.message().to_string()))
                .unwrap_or_else(|| "statistics statement failed".into()),
            user_error: None,
            target_binding_failure: None,
            source: None,
            statistics_failure: failure,
            publication_failure,
            publication_terminal,
        })
    }

    pub(super) fn invalid_analyze_property(message: impl Into<String>) -> Self {
        let user = novarocks_sql::analyze_error::AnalyzeError::invalid_analyze_property(message)
            .to_user_error(None);
        Self {
            message: user.message().to_string(),
            user_error: Some(user),
            ..Self::new("")
        }
    }

    pub(crate) fn to_query_service_error(
        &self,
    ) -> novarocks_query::session_error::QueryServiceError {
        use novarocks_query::{
            execution_error::{ExecutionFailureInput, ExecutionFailureSite},
            session_error::{QueryServiceError, QueryServiceErrorKind},
        };
        let mut error = if let Some(failure) = &self.publication_failure {
            QueryServiceError::from_execution_failure(ExecutionFailureInput::new(
                failure.fact(),
                novarocks_execution_types::SafeDetail::new(failure.public_message())
                    .expect("fixed statistics publication detail fits safe boundary"),
                ExecutionFailureSite::Coordinator,
            ))
            .with_compile_control_provenance(failure.compile_control())
        } else if let Some(failure) = &self.statistics_failure {
            failure.error.clone()
        } else if let (Some(user), Some(source)) = (&self.user_error, &self.source) {
            QueryServiceError::from_user_error_with_cause(
                user.clone(),
                novarocks_failure_types::SharedFailureCause::new(source.clone()),
            )
        } else if let Some(source) = &self.source {
            QueryServiceError::from_failure_cause(novarocks_failure_types::SharedFailureCause::new(
                source.clone(),
            ))
        } else if let Some(user) = &self.user_error {
            QueryServiceError::from_user_error(user.clone())
        } else {
            QueryServiceError::new(QueryServiceErrorKind::Internal, &self.message)
        };
        if let Some(terminal) = &self.publication_terminal {
            if error.execution_failure().is_none() && terminal.do_not_retry() {
                let header = terminal.header();
                let disposition = match terminal.disposition() {
                    novarocks_connector_types::LakePublicationDisposition::KnownCommitted => {
                        "KnownCommitted"
                    }
                    novarocks_connector_types::LakePublicationDisposition::CommitUnknown => {
                        "CommitUnknown"
                    }
                    novarocks_connector_types::LakePublicationDisposition::KnownUncommitted => {
                        unreachable!()
                    }
                };
                let message = format!(
                    "{} (lake publication id={} family={} disposition={} do_not_retry=true; do not retry statement)",
                    error.message(),
                    header.publication_id(),
                    header.family().as_str(),
                    disposition
                );
                error = QueryServiceError::with_publication_terminal(message, terminal.clone())
                    .with_compile_control(error.compile_control_error())
                    .with_compile_control_provenance(error.compile_control_provenance());
            } else {
                error = error.attach_publication_terminal(terminal.clone());
            }
        }
        error
    }

    pub const fn target_binding_failure(&self) -> Option<ConnectorTableObjectBindingFailure> {
        self.target_binding_failure
    }
}

impl fmt::Display for StatisticsApplicationError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.message)
    }
}

impl std::error::Error for StatisticsApplicationError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        self.source
            .as_ref()
            .map(|source| source as &(dyn std::error::Error + 'static))
    }
}

#[cfg(test)]
mod tests {
    use super::super::publication::{
        StatisticsPublicationFailure, StatisticsPublicationOutcome as O,
    };
    use super::*;
    use novarocks_failure_types::FailureProjection;
    fn target() -> StatisticsTableTarget {
        StatisticsTableTarget {
            catalog: "ice".into(),
            namespace: "db".into(),
            table: "t".into(),
        }
    }
    #[tokio::test]
    async fn analyze_and_show_stats_authorize_their_own_columns_before_collection_or_reuse() {
        use arrow::datatypes::{DataType, Field, Fields};
        use novarocks_access_control::{AccessError, AccessSubject};
        use novarocks_access_control_testkit::{Call, TestPolicy};
        use novarocks_connector_types::{
            ConnectorTableColumnPlanningFact as Fact, ConnectorTableColumnRole as Role,
            ConnectorTableColumnVisibility as Visibility,
        };
        for lineage in [false, true] {
            let mut handles = vec!["id", "other", "_file", "_pos", "_spec_id", "_partition"];
            if lineage {
                handles.extend(["_row_id", "_last_updated_sequence_number"])
            }
            let all: Names = handles.iter().copied().map(String::from).collect();
            let star: Names = ["id".into(), "other".into()].into();
            handles.push("internal_write_input");
            let mut facts = Vec::new();
            let fields: Fields = handles
                .iter()
                .enumerate()
                .map(|(ordinal, &name)| {
                    let mut field = Field::new(name, DataType::Int64, false);
                    let visibility = if star.contains(name) {
                        Visibility::Sql
                    } else {
                        field = field.with_metadata(std::collections::HashMap::from([(
                            CONNECTOR_FIELD_HIDDEN_FROM_SQL.to_owned(),
                            "true".to_owned(),
                        )]));
                        Visibility::Hidden
                    };
                    let role = if name.starts_with('_') {
                        Role::RowLineageSystem
                    } else {
                        Role::Ordinary
                    };
                    facts.push(Fact::new(ordinal as u32, visibility, role));
                    Arc::new(field)
                })
                .collect();
            let columns = handle_names(&fields, &facts);
            assert_eq!(columns, all);
            let policy = Arc::new(TestPolicy::default());
            let access = StatementAccess {
                subject: AccessSubject::new("alice", vec![]).unwrap(),
                policy: policy.clone(),
            };
            let target = target();
            target.check_show_stats(&access, &fields).await.unwrap();
            target
                .check_analyze(&access, columns.clone())
                .await
                .unwrap();
            let request = StatisticsAttemptRequest {
                operation_id: LakePublicationId::try_from_uuid(uuid::Uuid::now_v7()).unwrap(),
                connector_catalog_name: "ice".into(),
                namespace: "db".into(),
                table: "t".into(),
                object_id: vec![1],
                columns: StatisticsColumnIntent::Explicit(vec!["id".into()]),
            };
            let collected = super::super::attempt_executor::resolve_columns(
                &request,
                &sql_visible_columns(&fields),
            )
            .unwrap();
            assert_eq!(
                collected
                    .iter()
                    .map(|field| field.name().as_str())
                    .collect::<Vec<_>>(),
                ["id"]
            );
            let name = || TableName::new("db", "t");
            let read = |columns| {
                Call::Catalog(
                    "ice".into(),
                    CatalogAction::SelectFromColumns {
                        table: name(),
                        branch: None,
                        columns,
                    },
                )
            };
            let write = Call::Catalog(
                "ice".into(),
                CatalogAction::InsertIntoTable {
                    table: name(),
                    branch: None,
                },
            );
            let calls = || {
                policy
                    .calls()
                    .into_iter()
                    .map(|(_, call)| call)
                    .collect::<Vec<_>>()
            };
            assert_eq!(
                calls(),
                [read(star.clone()), read(all.clone()), write.clone()]
            );
            // A repeated invocation on the same target cannot reuse authorization.
            let hidden = if lineage { "_row_id" } else { "_file" };
            policy.decide(move |_, call| match call {
                Call::Catalog(_, CatalogAction::SelectFromColumns { columns, .. })
                    if columns.contains(hidden) =>
                {
                    Err(AccessError::Denied("hidden field".into()))
                }
                _ => Ok(()),
            });
            assert!(
                target
                    .check_analyze(&access, columns.clone())
                    .await
                    .is_err()
            );
            assert_eq!(calls().last(), Some(&read(all)));
            target.check_show_stats(&access, &fields).await.unwrap();
            policy.decide(|_, call| match call {
                Call::Catalog(_, CatalogAction::InsertIntoTable { .. }) => {
                    Err(AccessError::Denied("write".into()))
                }
                _ => Ok(()),
            });
            assert!(target.check_analyze(&access, columns).await.is_err());
            assert_eq!(calls().last(), Some(&write));
        }
    }

    fn failed() -> StatisticsPublicationFailure {
        let original = novarocks_scalar_types::CompileControlError::ResourceExhausted;
        StatisticsPublicationFailure::capture(
            original.failure_fact(),
            Some(original.provenance()),
            &"private Puffin path and credential",
        )
    }
    #[test]
    fn no_op_and_committed_success_do_not_manufacture_statement_failures() {
        for outcome in [
            O::NoOp {
                finalization_failure: None,
                cleanup_failure: Some(failed()),
            },
            O::KnownCommitted {
                finalization_failure: None,
                cleanup_failure: Some(failed()),
            },
        ] {
            assert!(
                StatisticsApplicationError::from_statistics_attempt(
                    novarocks_connector_types::testkit::lake_publication_id(),
                    &target(),
                    &Ok(outcome)
                )
                .is_none()
            );
        }
    }
    #[test]
    fn publication_errors_keep_no_op_committed_unknown_and_retry_dispositions_distinct() {
        use novarocks_connector_types::LakePublicationDisposition as D;
        for (outcome, disposition) in [
            (
                O::NoOp {
                    finalization_failure: Some(failed()),
                    cleanup_failure: None,
                },
                None,
            ),
            (
                O::KnownCommitted {
                    finalization_failure: Some(failed()),
                    cleanup_failure: None,
                },
                Some(D::KnownCommitted),
            ),
            (
                O::KnownUncommitted {
                    failure: failed(),
                    cleanup_failure: None,
                },
                Some(D::KnownUncommitted),
            ),
            (
                O::CommitUnknown { failure: failed() },
                Some(D::CommitUnknown),
            ),
        ] {
            let id = novarocks_connector_types::testkit::lake_publication_id();
            let error =
                StatisticsApplicationError::from_statistics_attempt(id, &target(), &Ok(outcome))
                    .unwrap()
                    .to_query_service_error();
            assert_eq!(
                error
                    .publication_terminal()
                    .map(|terminal| terminal.disposition()),
                disposition
            );
            if let Some(terminal) = error.publication_terminal() {
                assert_eq!(terminal.header().publication_id(), id);
                assert_eq!(terminal.do_not_retry(), disposition.unwrap().do_not_retry());
            }
            assert_eq!(error.execution_failure().unwrap().fact(), failed().fact());
            assert!(!error.message().contains("private Puffin"));
            assert!(error.compile_control_provenance().is_some());
        }
    }
    #[test]
    fn missing_analyze_target_preserves_both_table_not_found_and_original_cause() {
        let original = ConnectorError::new(
            novarocks_connector_types::ConnectorErrorKind::NotFound,
            "opaque original miss",
        );
        let error = StatisticsApplicationError::from_target_error(original.clone(), &target())
            .to_query_service_error();
        assert_eq!(
            error.user_error().unwrap().code().as_str(),
            "sql.analyze.unknown_table"
        );
        assert_eq!(
            error
                .failure_cause()
                .unwrap()
                .downcast_ref::<ConnectorError>()
                .unwrap(),
            &original
        );
        assert!(error.message().contains("ice.db.t"));
        let unsupported = ConnectorError::new(
            novarocks_connector_types::ConnectorErrorKind::Unsupported,
            "unsupported relation",
        );
        assert!(
            StatisticsApplicationError::from_target_error(unsupported, &target())
                .to_query_service_error()
                .execution_failure()
                .is_some()
        );
    }
    #[test]
    fn connector_source_survives_statement_error_projection() {
        let original = ConnectorError::new(
            novarocks_connector_types::ConnectorErrorKind::Unsupported,
            "source relation is unsupported",
        );
        let error = StatisticsApplicationError::from_connector_error(original.clone())
            .to_query_service_error();
        assert_eq!(
            error.execution_failure().unwrap().fact(),
            original.failure_fact()
        );
        assert_eq!(
            error
                .failure_cause()
                .unwrap()
                .downcast_ref::<ConnectorError>()
                .unwrap(),
            &original
        );
    }
}
