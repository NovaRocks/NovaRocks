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

//! Test-only server half of the IMV statelessness harness.
//!
//! `novarocks_imv_stateless_rebuild` observes the public V and its exact
//! managed storage documents directly from the lake and reports its exact document revisions.
//!
//! The development FE requires a finite grant for the current launch.
//! The SQL runner invokes this procedure through `@imv_stateless_rebuild`.
//!
//! `package` requires readable V/B/L/C and `provenance` requires an exact
//! published P. An MV created but never refreshed has no P and reports `package`.

use std::sync::Arc;

use novarocks_catalog_types::naming::normalize_identifier;
use novarocks_connector_api::connector::{
    ConnectorControlPlanningPin, ConnectorControlResolver, ConnectorRequestContext,
};
use novarocks_connector_types::ConnectorViewIdentity;
use novarocks_connector_types::{CatalogName, ConnectorError, ConnectorErrorKind};
use novarocks_query::admitted_query_context::RequestContext;
use novarocks_query::api::{LocalResultProducer, OwnedLocalResult};
use novarocks_query::protocol_delivery::QuerySessionOutput as StatementResult;
use novarocks_query::session_error::{QueryServiceError, QueryServiceErrorKind};
use novarocks_query::sql::PreparedMaintenanceCall;
use novarocks_sql_parser::ast::LiteralKind;

pub use novarocks_query::sql::materialized_view::STATELESS_REBUILD as PROCEDURE_NAME;

/// Fidelity level a stateless rebuild is expected to reconstruct. Mirrors the
/// sql-test runner's `ImvStatelessLevel`, but is a separate type because the
/// runner lives in a different crate.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum StatelessLevel {
    Baseline,
    Package,
    Provenance,
}

impl StatelessLevel {
    fn from_sql(s: &str) -> Result<Self, String> {
        match s.trim().to_ascii_lowercase().as_str() {
            "baseline" => Ok(Self::Baseline),
            "package" => Ok(Self::Package),
            "provenance" => Ok(Self::Provenance),
            other => Err(format!(
                "unknown stateless rebuild level `{other}`; expected one of baseline, package, provenance"
            )),
        }
    }

    fn as_sql(self) -> &'static str {
        match self {
            Self::Baseline => "baseline",
            Self::Package => "package",
            Self::Provenance => "provenance",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ImvStatelessRebuildRequest {
    pub catalog: String,
    pub namespace: String,
    pub mv: String,
    pub required_level: StatelessLevel,
}

impl ImvStatelessRebuildRequest {
    /// Lowers the one test-only procedure directly from parser-owned syntax.
    /// A non-target procedure remains a route miss for the command router.
    pub(crate) fn from_typed_call(
        statement: &PreparedMaintenanceCall,
        current_database: &str,
    ) -> Result<Option<Self>, String> {
        let name_parts = statement
            .procedure
            .parts
            .iter()
            .map(|part| normalize_identifier(&part.value))
            .collect::<Result<Vec<_>, _>>()?;
        let [catalog, namespace, procedure] = name_parts.as_slice() else {
            return Err("CALL procedure name must be catalog.system.procedure".to_string());
        };
        if procedure != PROCEDURE_NAME {
            return Ok(None);
        }
        if namespace != "system" {
            return Err("Iceberg procedures must use system namespace".to_string());
        }

        let table = typed_string_argument(statement, "table")?
            .ok_or_else(|| format!("{PROCEDURE_NAME} requires a `table` argument"))?;
        let (namespace, mv) = split_table_reference(table, current_database)?;
        let required_level = match typed_string_argument(statement, "level")? {
            Some(level) => StatelessLevel::from_sql(level)?,
            None => StatelessLevel::Package,
        };
        Ok(Some(Self {
            catalog: catalog.clone(),
            namespace,
            mv,
            required_level,
        }))
    }
}

fn typed_string_argument<'a>(
    statement: &'a PreparedMaintenanceCall,
    name: &str,
) -> Result<Option<&'a str>, String> {
    for argument in &statement.arguments {
        let Some(argument_name) = &argument.name else {
            continue;
        };
        if normalize_identifier(&argument_name.value)? != name {
            continue;
        }
        let LiteralKind::String(value) = &argument.value.kind else {
            return Err(format!(
                "{PROCEDURE_NAME} `{name}` must be a string literal"
            ));
        };
        return Ok(Some(value.as_str()));
    }
    Ok(None)
}

/// Split a `table` argument into `(namespace, mv)`. A bare name inherits the
/// current database as its namespace; a two-part `namespace.mv` is used as-is;
/// anything with more parts is rejected.
fn split_table_reference(table: &str, current_database: &str) -> Result<(String, String), String> {
    let parts: Vec<&str> = table.split('.').collect();
    match parts.as_slice() {
        [mv] => Ok((current_database.to_string(), (*mv).to_string())),
        [namespace, mv] => Ok(((*namespace).to_string(), (*mv).to_string())),
        _ => Err(format!(
            "{PROCEDURE_NAME} `table` must be `<mv>` or `<namespace>.<mv>`, got `{table}`"
        )),
    }
}

pub fn execute_typed_novarocks_imv_stateless_rebuild(
    connector_control: &dyn ConnectorControlResolver,
    services: &crate::actions::mv_action::MvExecutionServices,
    statement: &PreparedMaintenanceCall,
    request: &RequestContext,
    connector_context: ConnectorRequestContext,
) -> Result<Option<StatementResult>, QueryServiceError> {
    let Some(req) = ImvStatelessRebuildRequest::from_typed_call(
        statement,
        request.session().current_database(),
    )
    .map_err(rebuild_result_error)?
    else {
        return Ok(None);
    };
    let controls = services
        .controls
        .as_ref()
        .ok_or_else(|| rebuild_result_error("MV test CALL requires explicit authorization"))?;
    let claim = controls
        .claim_call(
            &req.catalog,
            &req.namespace,
            &req.mv,
            req.required_level.as_sql(),
        )
        .map_err(rebuild_result_error)?;
    execute_request_with_context(
        connector_control,
        services.blocking.runtime(),
        &req,
        connector_context,
        claim,
        novarocks_query::command_result::local_command_producer(request)?,
    )
    .map(Some)
}

fn execute_request_with_context(
    connector_control: &dyn ConnectorControlResolver,
    runtime: &tokio::runtime::Handle,
    req: &ImvStatelessRebuildRequest,
    connector_context: ConnectorRequestContext,
    mut claim: novarocks_dev_controls::scope::ActionClaim,
    producer: LocalResultProducer,
) -> Result<StatementResult, QueryServiceError> {
    let catalog_name = CatalogName::parse(&req.catalog).map_err(|error| {
        rebuild_result_error(format!("parse stateless rebuild catalog identity: {error}"))
    })?;
    let exact_lease = ConnectorControlResolver::acquire_current(connector_control, &catalog_name)
        .map_err(|error| {
        rebuild_result_error(format!(
            "acquire stateless rebuild catalog generation: {error}"
        ))
    })?;
    let identity = ConnectorViewIdentity {
        catalog_name,
        namespace: Arc::from(req.namespace.as_str()),
        view: Arc::from(req.mv.as_str()),
    };
    let documents =
        observe_current_documents(runtime, &exact_lease, identity, connector_context.clone())
            .map_err(rebuild_result_error)?;
    let definition = documents.versions.definition_revision();
    let interpretation = documents.versions.interpretation_revision();
    let publication = documents.publication_revision;
    let text_bytes = 2
        * (definition.as_bytes().len()
            + interpretation.as_bytes().len()
            + publication
                .as_ref()
                .map_or(0, |revision| revision.as_bytes().len()));
    let _text_backing = producer.reserve(text_bytes)?;
    let definition = hex::encode(definition.as_bytes());
    let interpretation = hex::encode(interpretation.as_bytes());
    let publication = publication.map(|revision| hex::encode(revision.as_bytes()));

    claim
        .record_hit()
        .map_err(|error| rebuild_result_error(error.to_string()))?;
    // The caller confirms the reported level is at least the one it requested.
    let result = build_rebuild_result(
        producer,
        available_level(publication.is_some()),
        &definition,
        &interpretation,
        publication.as_deref(),
        "lake-documents",
    )?;
    Ok(StatementResult::Local(result, None))
}

fn available_level(has_publication: bool) -> StatelessLevel {
    if has_publication {
        StatelessLevel::Provenance
    } else {
        StatelessLevel::Package
    }
}

/// Read the named view and its exact storage directly from the lake.
fn observe_current_documents(
    runtime: &tokio::runtime::Handle,
    planning: &ConnectorControlPlanningPin,
    identity: ConnectorViewIdentity,
    context: ConnectorRequestContext,
) -> Result<crate::persistence::keyed_documents::MvKeyedObservedCurrentDocuments, String> {
    use super::lake_rebuild::current_from_storage_documents;
    use crate::storage::NamedViewStorage;
    use crate::storage::observe_public_view_storage;
    use novarocks_catalog::query_catalog::relation::observe_public_view;

    let observe = async {
        let view = observe_public_view(planning, identity, context.clone(), None)
            .await?
            .ok_or_else(|| {
                ConnectorError::new(ConnectorErrorKind::NotFound, "public view does not exist")
            })?;
        let NamedViewStorage::Managed {
            original,
            documents,
        } = observe_public_view_storage(planning, &view, context.clone(), None).await?
        else {
            return Err(ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "public view does not resolve to managed materialized view storage",
            )
            .into());
        };
        current_from_storage_documents(planning, &original, *documents, &view, context)
    };
    match tokio::runtime::Handle::try_current() {
        Ok(_) => tokio::task::block_in_place(|| runtime.block_on(observe)),
        Err(_) => runtime.block_on(observe),
    }
    .map_err(|error| format!("observe stateless rebuild lake documents: {error}"))
}

fn build_rebuild_result(
    producer: LocalResultProducer,
    available: StatelessLevel,
    definition_revision: &str,
    interpretation_revision: &str,
    publication_revision: Option<&str>,
    rebuild_source: &str,
) -> Result<OwnedLocalResult, QueryServiceError> {
    producer.nullable_text_row(&[
        ("AvailableLevel", false, Some(available.as_sql())),
        ("DefinitionRevision", false, Some(definition_revision)),
        (
            "InterpretationRevision",
            false,
            Some(interpretation_revision),
        ),
        ("PublicationRevision", true, publication_revision),
        ("RebuildSource", false, Some(rebuild_source)),
    ])
}

fn rebuild_result_error(detail: impl Into<String>) -> QueryServiceError {
    QueryServiceError::new(QueryServiceErrorKind::Internal, detail)
}

#[cfg(test)]
mod tests {
    use super::*;
    use novarocks_sql_parser::{ast::TrinoStatement, parser::parse_statement};

    #[test]
    fn available_level_tracks_exact_publication_presence() {
        assert_eq!(available_level(false), StatelessLevel::Package);
        assert_eq!(available_level(true), StatelessLevel::Provenance);
    }

    #[test]
    fn level_round_trips_case_insensitive() {
        for (input, expected) in [
            ("baseline", StatelessLevel::Baseline),
            ("Package", StatelessLevel::Package),
            ("PROVENANCE", StatelessLevel::Provenance),
        ] {
            let parsed = StatelessLevel::from_sql(input).unwrap();
            assert_eq!(parsed, expected);
            assert_eq!(StatelessLevel::from_sql(parsed.as_sql()).unwrap(), expected);
        }
    }

    #[test]
    fn level_rejects_unknown() {
        assert!(StatelessLevel::from_sql("wipe").is_err());
        let err = StatelessLevel::from_sql("partial").unwrap_err();
        assert!(err.contains("unknown stateless rebuild level"), "{err}");
    }

    fn parse_request(
        sql: &str,
        current_database: &str,
    ) -> Result<ImvStatelessRebuildRequest, String> {
        let TrinoStatement::Call(statement) =
            parse_statement(sql).map_err(|error| error.to_string())?
        else {
            return Err("expected typed CALL statement".to_string());
        };
        let prepared =
            PreparedMaintenanceCall::from_trino(&statement).map_err(|error| error.to_string())?;
        ImvStatelessRebuildRequest::from_typed_call(&prepared, current_database)?
            .ok_or_else(|| "expected stateless rebuild procedure".to_string())
    }

    #[test]
    fn from_call_parses_two_part_table_and_level() {
        let req = parse_request(
            "CALL ice.system.novarocks_imv_stateless_rebuild(\"table\" => 'analytics.mv_orders', level => 'baseline')",
            "default_db",
        )
        .unwrap();
        assert_eq!(req.catalog, "ice");
        assert_eq!(req.namespace, "analytics");
        assert_eq!(req.mv, "mv_orders");
        assert_eq!(req.required_level, StatelessLevel::Baseline);
    }

    #[test]
    fn from_call_bare_table_defaults_namespace_to_current_database() {
        let req = parse_request(
            "CALL ice.system.novarocks_imv_stateless_rebuild(\"table\" => 'mv_orders')",
            "analytics",
        )
        .unwrap();
        assert_eq!(req.namespace, "analytics");
        assert_eq!(req.mv, "mv_orders");
    }

    #[test]
    fn from_call_defaults_level_to_package() {
        let req = parse_request(
            "CALL ice.system.novarocks_imv_stateless_rebuild(\"table\" => 'analytics.mv_orders')",
            "default_db",
        )
        .unwrap();
        assert_eq!(req.required_level, StatelessLevel::Package);
    }

    #[test]
    fn typed_call_normalizes_quoted_procedure_and_argument_identifiers() {
        let req = parse_request(
            "CALL \"ICE\".\"SYSTEM\".\"NOVAROCKS_IMV_STATELESS_REBUILD\"(\"TABLE\" => 'analytics.mv_orders', \"LEVEL\" => 'PACKAGE')",
            "default_db",
        )
        .unwrap();

        assert_eq!(req.catalog, "ice");
        assert_eq!(req.required_level, StatelessLevel::Package);
    }

    #[test]
    fn from_call_requires_table_argument() {
        let err = parse_request(
            "CALL ice.system.novarocks_imv_stateless_rebuild(level => 'package')",
            "default_db",
        )
        .unwrap_err();
        assert!(err.contains("requires a `table` argument"), "{err}");
    }

    #[test]
    fn from_call_rejects_three_part_table() {
        let err = parse_request(
            "CALL ice.system.novarocks_imv_stateless_rebuild(\"table\" => 'ice.analytics.mv_orders')",
            "default_db",
        )
        .unwrap_err();
        assert!(
            err.contains("`table` must be `<mv>` or `<namespace>.<mv>`"),
            "{err}"
        );
    }

    #[test]
    fn explicit_rebuild_level_must_be_a_supported_string_literal() {
        use novarocks_query::api::CommandErrorKind;
        use novarocks_sql_parser::{ast::TrinoStatement, parser};

        let sql = r#"CALL ice.system.novarocks_imv_stateless_rebuild("table" => 'orders', level => 'provenance')"#;
        let expected = ImvStatelessRebuildRequest {
            catalog: "ice".into(),
            namespace: "analytics".into(),
            mv: "orders".into(),
            required_level: StatelessLevel::Provenance,
        };
        assert_eq!(parse_request(sql, "analytics").unwrap(), expected);
        for (level, reason) in [
            ("NULL", "`level` must be a string literal"),
            ("1", "`level` must be a string literal"),
            ("'other'", "unknown stateless rebuild level"),
        ] {
            let sql = format!(
                r#"CALL ice.system.novarocks_imv_stateless_rebuild("table" => 'orders', level => {level})"#
            );
            let error = parse_request(&sql, "analytics").unwrap_err();
            assert!(error.contains(reason), "{sql}: {error}");
        }
        let sql = r#"CALL ice.system.novarocks_imv_stateless_rebuild("table" => 'orders', level => lower('PACKAGE'))"#;
        let TrinoStatement::Call(parsed) = parser::parse_statement(sql).unwrap() else {
            panic!("expected CALL");
        };
        let error = PreparedMaintenanceCall::from_trino(&parsed).unwrap_err();
        assert_eq!(error.kind(), CommandErrorKind::Unsupported);
    }

    #[test]
    fn typed_call_lowerer_defers_non_target_procedures() {
        let source = r#"CALL ice.system.unknown_proc("table" => 'analytics.mv_orders')"#;
        let TrinoStatement::Call(statement) = parse_statement(source).unwrap() else {
            panic!("expected typed CALL statement");
        };

        assert_eq!(
            ImvStatelessRebuildRequest::from_typed_call(
                &PreparedMaintenanceCall::from_trino(&statement).unwrap(),
                "default_db",
            )
            .unwrap(),
            None
        );
    }
}
