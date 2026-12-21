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

pub(crate) mod inventory;

use novarocks_connector_api::connector::{
    ConnectorControlPlanningPin, ConnectorControlResolver, ConnectorRequestContext,
    ConnectorTableObjectCaptureRequest, ConnectorTableResolution,
};
use novarocks_connector_types::{
    CatalogName, ConnectorError, ConnectorErrorKind, ConnectorTableIdentity,
    ConnectorTableObjectId, ConnectorTableObjectSelector,
};
use std::sync::Arc;

use crate::catalog_application::resolver::ResolvedTableTarget;

/// Remove this transition when owner-authorized MV execution is available.
/// The role's configured modes cover all catalogs, including unrelated ones.
pub(crate) const MV_DATA_UNAVAILABLE: &str =
    "Materialized view data operations are not supported with restrictive access control";

pub(crate) fn check_mv_data_operation(
    host: &novarocks_catalog::ConnectorControlHost,
) -> Result<(), novarocks_query::api::CommandError> {
    if host.restrict_materialized_views() {
        return Err(novarocks_sql::compiler::SqlCompileError::access(
            novarocks_access_control::AccessError::NotSupported(MV_DATA_UNAVAILABLE.into()),
            novarocks_sql_parser::SYNTHETIC,
        )
        .into());
    }
    Ok(())
}

/// Inspect only the table already retained by relation resolution. In
/// particular a private-looking name alone does not identify managed storage.
pub(crate) fn is_managed_storage(
    pin: &ConnectorControlPlanningPin,
    metadata: &novarocks_connector_api::connector::ConnectorTableMetadata,
    context: ConnectorRequestContext,
) -> Result<bool, novarocks_sql::compiler::SqlCompileError> {
    use super::view_read::connector_error;
    use novarocks_connector_api::connector::document_storage::KeyedDocumentReadError;
    if pin.binding().descriptor().connector_name.as_str() != "iceberg" {
        return Ok(false);
    }
    let documents = pin
        .derive_document_storage_lease()
        .map_err(connector_error)?;
    let observed = documents
        .project_keyed_documents_from_observed(metadata, context)
        .map_err(|error| match error {
            KeyedDocumentReadError::Invalid(error) => connector_error(error),
            other => novarocks_sql::compiler::SqlCompileError::CompilationSource(
                novarocks_failure_types::SharedFailureCause::new(other),
            ),
        })?;
    Ok(is_materialized_view_documents(&observed)
        || novarocks_connector_api::connector::aggregate_state_storage_owner(&observed.slots)
            .map_err(connector_error)?
            .is_some())
}

/// Read-only classification from the document owner's actual managed facts.
pub(crate) fn is_materialized_view_documents(
    view: &novarocks_connector_api::connector::KeyedDocumentView,
) -> bool {
    view.roots
        .contains_key(novarocks_mv::persistence::keyed_documents::MV_DOCUMENT_OWNER)
        || view.slots.keys().any(|slot| slot.owner == "novarocks.mv")
        || view
            .versions
            .values()
            .any(|version| version.owner() == "novarocks.mv")
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum IcebergMvUserMutation {
    Insert,
    Update,
    Delete,
    Merge,
    Truncate,
    DropTable,
    AlterTable,
    Maintenance,
}

impl IcebergMvUserMutation {
    fn guidance(self) -> &'static str {
        match self {
            IcebergMvUserMutation::Insert
            | IcebergMvUserMutation::Update
            | IcebergMvUserMutation::Delete
            | IcebergMvUserMutation::Merge
            | IcebergMvUserMutation::Truncate => "use REFRESH MATERIALIZED VIEW to update it",
            IcebergMvUserMutation::DropTable => "use DROP MATERIALIZED VIEW",
            IcebergMvUserMutation::AlterTable => {
                "use ALTER MATERIALIZED VIEW for MV metadata changes"
            }
            IcebergMvUserMutation::Maintenance => {
                "use ALTER MATERIALIZED VIEW or DROP MATERIALIZED VIEW"
            }
        }
    }
}

/// Reject a user mutation of an Iceberg-backed materialized-view table.
///
/// The guard observes the canonical managed marker through the exact-generation
/// document lease. Command kernels use this entry directly; they must not
/// reconstruct an application facade or obtain a connector through the retired
/// connector registry.
pub fn reject_if_iceberg_mv_table_with_ports(
    connector_control: &dyn ConnectorControlResolver,
    storage_observation: &dyn novarocks_connector_api::connector::MvStorageObservationPort,
    target: &ResolvedTableTarget,
    mutation: IcebergMvUserMutation,
    context: novarocks_connector_api::connector::ConnectorRequestContext,
) -> Result<(), String> {
    if target.connector_name.as_str() != "iceberg" {
        return Ok(());
    }

    let catalog_name = CatalogName::parse(&target.catalog)
        .map_err(|error| format!("parse Iceberg catalog identity for MV guard: {error}"))?;
    let exact_lease =
        ConnectorControlResolver::acquire_current(connector_control, &catalog_name)
            .map_err(|error| format!("acquire exact Iceberg generation for MV guard: {error}"))?;
    reject_if_iceberg_mv_table_with_planning_pin_and_context(
        storage_observation,
        &exact_lease,
        target,
        mutation,
        context,
    )
}

/// Apply the MV mutation guard through an already-admitted exact generation
/// and request context. Query-scoped callers use this form so any vended REST
/// response contributes to the same attempt collector rather than reopening
/// metadata under an unbound control-only context.
pub fn reject_if_iceberg_mv_table_with_planning_pin_and_context(
    _storage_observation: &dyn novarocks_connector_api::connector::MvStorageObservationPort,
    exact_lease: &ConnectorControlPlanningPin,
    target: &ResolvedTableTarget,
    mutation: IcebergMvUserMutation,
    context: ConnectorRequestContext,
) -> Result<(), String> {
    check_iceberg_mv_table_mutation(exact_lease, target, mutation, context)
        .map_err(|error| error.to_string())
}

pub(crate) enum IcebergMvMutationGuardError {
    TableBinding(ConnectorError),
    Other(String),
}

impl IcebergMvMutationGuardError {
    pub(crate) fn target_missing(&self) -> bool {
        matches!(self, Self::TableBinding(error) if error.kind() == ConnectorErrorKind::NotFound)
    }
}

impl From<String> for IcebergMvMutationGuardError {
    fn from(message: String) -> Self {
        Self::Other(message)
    }
}

impl std::fmt::Display for IcebergMvMutationGuardError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::TableBinding(error) => {
                write!(formatter, "bind MV mutation guard target: {error}")
            }
            Self::Other(message) => formatter.write_str(message),
        }
    }
}

/// Preserve exact absence from the base-table binding for DROP TABLE.
pub(crate) fn check_iceberg_mv_table_mutation(
    exact_lease: &ConnectorControlPlanningPin,
    target: &ResolvedTableTarget,
    mutation: IcebergMvUserMutation,
    context: ConnectorRequestContext,
) -> Result<(), IcebergMvMutationGuardError> {
    if target.connector_name.as_str() != "iceberg" {
        return Ok(());
    }

    let catalog_name = CatalogName::parse(&target.catalog)
        .map_err(|error| format!("parse Iceberg catalog identity for MV guard: {error}"))?;
    if exact_lease.binding().descriptor().catalog_name != catalog_name {
        return Err(
            "MV mutation guard planning pin does not match the target connector"
                .to_string()
                .into(),
        );
    }
    let context = crate::connector::context_for_planning_pin(exact_lease, context)?;
    let identity = ConnectorTableIdentity {
        catalog_name,
        namespace: Arc::from(target.namespace.as_str()),
        table: Arc::from(target.table.as_str()),
    };
    let binding = exact_lease
        .binding()
        .metadata()
        .capture_table_object_binding(ConnectorTableObjectCaptureRequest {
            table: identity.clone(),
            resolution: ConnectorTableResolution::StrictBaseTable,
            selector: ConnectorTableObjectSelector::Current,
            context: context.clone(),
        })
        .map_err(IcebergMvMutationGuardError::TableBinding)?;
    if binding.metadata.identity != identity {
        return Err(
            "connector loaded a different table while checking the MV mutation guard"
                .to_string()
                .into(),
        );
    }
    let documents = exact_lease
        .derive_document_storage_lease()
        .map_err(|error| format!("derive MV mutation guard document lease: {error}"))?;
    let request = crate::mv::domain::staged_create::keyed_request(
        &documents,
        identity,
        binding.object_id,
        context,
    );
    let view = match documents.observe_keyed_documents(request.clone()) {
        Ok(view) => view,
        Err(error) => return Err(format!("observe MV mutation guard: {error}").into()),
    };
    if novarocks_connector_api::connector::aggregate_state_storage_owner(&view.slots)
        .map_err(|error| format!("observe aggregate state ownership: {error}"))?
        .is_some()
    {
        return Err(private_state_denial(target).into());
    }
    if is_materialized_view_documents(&view) {
        // The Connector marker decides denial. Keep its actual negative
        // management observation, without refreshing an unrelated Accelerator.
        return Err(format!(
            "table {}.{}.{} is a materialized view; {}",
            target.catalog,
            target.namespace,
            target.table,
            mutation.guidance()
        )
        .into());
    }

    Ok(())
}

/// Same exact lease and root guard after direct physical awaits.
pub(crate) async fn reject_if_iceberg_mv_table_with_planning_pin_and_context_async(
    _storage_observation: &dyn novarocks_connector_api::connector::MvStorageObservationPort,
    exact_lease: &ConnectorControlPlanningPin,
    target: &ResolvedTableTarget,
    mutation: IcebergMvUserMutation,
    context: ConnectorRequestContext,
) -> Result<(), novarocks_query::session_error::QueryServiceError> {
    if target.connector_name.as_str() != "iceberg" {
        return Ok(());
    }

    let catalog_name = CatalogName::parse(&target.catalog).map_err(|error| {
        super::application::application_error(format!(
            "parse Iceberg catalog identity for MV guard: {error}"
        ))
    })?;
    if exact_lease.binding().descriptor().catalog_name != catalog_name {
        return Err(super::application::application_error(
            "MV mutation guard planning pin does not match the target connector",
        ));
    }
    let context = crate::connector::context_for_planning_pin_typed(exact_lease, context)
        .map_err(super::application::connector_application_error)?;
    let identity = ConnectorTableIdentity {
        catalog_name,
        namespace: Arc::from(target.namespace.as_str()),
        table: Arc::from(target.table.as_str()),
    };
    let binding = exact_lease
        .binding()
        .metadata()
        .capture_table_object_binding_async(ConnectorTableObjectCaptureRequest {
            table: identity.clone(),
            resolution: ConnectorTableResolution::StrictBaseTable,
            selector: ConnectorTableObjectSelector::Current,
            context: context.clone(),
        })
        .await
        .map_err(super::application::connector_application_error)?;
    reject_bound_iceberg_mv_table_async(exact_lease, target, mutation, context, identity, binding)
        .await
        .map(drop)
}

/// Same original guard algorithm, with the selected generation's governed binding CPU.
pub(crate) async fn reject_if_iceberg_mv_table_with_governed_planning_pin_and_context_async(
    _storage_observation: &dyn novarocks_connector_api::connector::MvStorageObservationPort,
    exact_lease: &ConnectorControlPlanningPin,
    target: &ResolvedTableTarget,
    mutation: IcebergMvUserMutation,
    context: ConnectorRequestContext,
    cpu: Arc<dyn novarocks_connector_api::connector::ConnectorMetadataCpuPort>,
) -> Result<(), novarocks_query::session_error::QueryServiceError> {
    guarded_iceberg_table_object_with_cpu(exact_lease, target, mutation, context, cpu)
        .await
        .map(drop)
}

/// Carry the exact object checked by the original MV guard to a later effect.
pub(crate) async fn guarded_iceberg_table_object_with_cpu(
    exact_lease: &ConnectorControlPlanningPin,
    target: &ResolvedTableTarget,
    mutation: IcebergMvUserMutation,
    context: ConnectorRequestContext,
    cpu: Arc<dyn novarocks_connector_api::connector::ConnectorMetadataCpuPort>,
) -> Result<Option<ConnectorTableObjectId>, novarocks_query::session_error::QueryServiceError> {
    if target.connector_name.as_str() != "iceberg" {
        return Ok(None);
    }

    let catalog_name = CatalogName::parse(&target.catalog).map_err(|error| {
        super::application::application_error(format!(
            "parse Iceberg catalog identity for MV guard: {error}"
        ))
    })?;
    if exact_lease.binding().descriptor().catalog_name != catalog_name {
        return Err(super::application::application_error(
            "MV mutation guard planning pin does not match the target connector",
        ));
    }
    let context = crate::connector::context_for_planning_pin_typed(exact_lease, context)
        .map_err(super::application::connector_application_error)?;
    let identity = ConnectorTableIdentity {
        catalog_name,
        namespace: Arc::from(target.namespace.as_str()),
        table: Arc::from(target.table.as_str()),
    };
    let (binding, _) = exact_lease
        .binding()
        .metadata()
        .capture_table_object_with_snapshot_cpu(
            ConnectorTableObjectCaptureRequest {
                table: identity.clone(),
                resolution: ConnectorTableResolution::StrictBaseTable,
                selector: ConnectorTableObjectSelector::Current,
                context: context.clone(),
            },
            cpu,
        )
        .await
        .map_err(super::application::connector_application_error)?;
    reject_bound_iceberg_mv_table_async(exact_lease, target, mutation, context, identity, binding)
        .await
        .map(Some)
}

async fn reject_bound_iceberg_mv_table_async(
    exact_lease: &ConnectorControlPlanningPin,
    target: &ResolvedTableTarget,
    mutation: IcebergMvUserMutation,
    context: ConnectorRequestContext,
    identity: ConnectorTableIdentity,
    binding: novarocks_connector_api::connector::ConnectorTableObjectBinding,
) -> Result<ConnectorTableObjectId, novarocks_query::session_error::QueryServiceError> {
    if binding.metadata.identity != identity {
        return Err(super::application::application_error(
            "connector loaded a different table while checking the MV mutation guard",
        ));
    }
    let documents = exact_lease
        .derive_document_storage_lease()
        .map_err(super::application::connector_application_error)?;
    let object_id = binding.object_id;
    let request = crate::mv::domain::staged_create::keyed_request(
        &documents,
        identity,
        object_id.clone(),
        context,
    );
    let observed = documents.observe_keyed_documents_async(request).await;
    check_iceberg_mv_observation(target, mutation, observed)?;
    Ok(object_id)
}

/// Apply the same user mutation guard using the already-admitted table.
pub(crate) fn reject_from_admitted_iceberg_table(
    exact_lease: &ConnectorControlPlanningPin,
    target: &ResolvedTableTarget,
    mutation: IcebergMvUserMutation,
    metadata: &novarocks_connector_api::connector::ConnectorTableMetadata,
    context: ConnectorRequestContext,
) -> Result<(), novarocks_query::session_error::QueryServiceError> {
    if target.connector_name.as_str() != "iceberg" {
        return Ok(());
    }
    let context = crate::connector::context_for_planning_pin_typed(exact_lease, context)
        .map_err(super::application::connector_application_error)?;
    let documents = exact_lease
        .derive_document_storage_lease()
        .map_err(super::application::connector_application_error)?;
    if metadata.identity.catalog_name.as_str() != target.catalog
        || metadata.identity.namespace.as_ref() != target.namespace
        || metadata.identity.table.as_ref() != target.table
    {
        return Err(super::application::application_error(
            "MV mutation guard target differs from its admitted table",
        ));
    }
    let observed = documents.project_keyed_documents_from_observed(metadata, context);
    check_iceberg_mv_observation(target, mutation, observed)
}

fn check_iceberg_mv_observation(
    target: &ResolvedTableTarget,
    mutation: IcebergMvUserMutation,
    observed: Result<
        novarocks_connector_api::connector::KeyedDocumentView,
        novarocks_connector_api::connector::document_storage::KeyedDocumentReadError,
    >,
) -> Result<(), novarocks_query::session_error::QueryServiceError> {
    let view = match observed {
        Ok(view) => view,
        Err(
            novarocks_connector_api::connector::document_storage::KeyedDocumentReadError::Invalid(
                error,
            ),
        ) => {
            return Err(super::application::connector_application_error(error));
        }
        Err(error) => {
            return Err(
                novarocks_query::session_error::QueryServiceError::from_failure_cause(
                    novarocks_failure_types::SharedFailureCause::new(error),
                ),
            );
        }
    };
    if novarocks_connector_api::connector::aggregate_state_storage_owner(&view.slots)
        .map_err(super::application::connector_application_error)?
        .is_some()
    {
        return Err(super::application::application_error(private_state_denial(
            target,
        )));
    }
    if is_materialized_view_documents(&view) {
        // Denial needs no projection install, evidence resolution or reload.
        // Existing unsettled effects remain with their original management owner.
        return Err(materialized_view_denial(target, mutation));
    }

    Ok(())
}

fn private_state_denial(target: &ResolvedTableTarget) -> String {
    format!(
        "table {}.{}.{} is private materialized view state",
        target.catalog, target.namespace, target.table,
    )
}

fn materialized_view_denial(
    target: &ResolvedTableTarget,
    mutation: IcebergMvUserMutation,
) -> novarocks_query::session_error::QueryServiceError {
    super::application::application_error(format!(
        "table {}.{}.{} is a materialized view; {}",
        target.catalog,
        target.namespace,
        target.table,
        mutation.guidance()
    ))
}

#[cfg(test)]
#[path = "iceberg_guard_context_tests.rs"]
mod context_tests;

#[cfg(test)]
#[test]
fn quoted_metadata_name_preserves_parser_identity() {
    use novarocks_sql_parser::{
        ast::{Relation, SetExpr, TrinoStatement},
        parser,
    };
    let source = r#"SELECT * FROM ice.sales."orders$files""#;
    let raw_query = parser::parse_query(source).unwrap();
    let SetExpr::Select(select) = raw_query.body.as_ref() else {
        panic!("SELECT");
    };
    let Some(Relation::Table(table)) = &select.from else {
        panic!("FROM table");
    };
    let parts = novarocks_sql::TableNameView::new(&table.name).parts();
    assert_eq!(parts.collect::<Vec<_>>(), ["ice", "sales", "orders$files"]);
    let last = table.name.parts.last().unwrap();
    assert!(last.quoted);
    assert_eq!(last.value, "orders$files");
    assert_eq!(
        &source[last.span.start()..last.span.end()],
        r#""orders$files""#
    );
    let source = r#"DELETE FROM ice.sales."orders$files" WHERE id=1"#;
    let TrinoStatement::Delete(delete) = parser::parse_statement(source).unwrap() else {
        panic!("DELETE target");
    };
    let parts = delete.table.name.parts;
    let last = parts.last().unwrap();
    assert_eq!(last.value, "orders$files");
    assert!(last.quoted);
    assert_eq!(
        &source[last.span.start()..last.span.end()],
        r#""orders$files""#
    );
}
