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

pub mod drops;
pub mod inventory;

use novarocks_connector_api::connector::{
    ConnectorControlPlanningPin, ConnectorRequestContext, ConnectorTableObjectCaptureRequest,
    ConnectorTableResolution,
};
use novarocks_connector_types::{
    CatalogName, ConnectorTableIdentity, ConnectorTableObjectId, ConnectorTableObjectSelector,
};
use std::sync::Arc;

use novarocks_catalog::resolver::ResolvedTableTarget;

/// Read-only classification from the document owner's actual managed facts.
pub fn is_materialized_view_documents(
    view: &novarocks_connector_api::connector::KeyedDocumentView,
) -> bool {
    view.roots
        .contains_key(crate::persistence::keyed_documents::MV_DOCUMENT_OWNER)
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

pub use novarocks_catalog::protection::StorageGuardError as IcebergMvMutationGuardError;

pub struct PrivateTableProtection;

use novarocks_table_write::protection::{WriteMutation, WriteProtection};
pub struct WriteTableProtection(
    pub std::sync::Arc<dyn novarocks_connector_api::connector::MvStorageObservationPort>,
);
impl From<WriteMutation> for IcebergMvUserMutation {
    fn from(value: WriteMutation) -> Self {
        match value {
            WriteMutation::Insert => Self::Insert,
            WriteMutation::Update => Self::Update,
            WriteMutation::Delete => Self::Delete,
            WriteMutation::Merge => Self::Merge,
            WriteMutation::Truncate => Self::Truncate,
            WriteMutation::ReplaceTable => Self::AlterTable,
        }
    }
}
#[async_trait::async_trait]
impl WriteProtection for WriteTableProtection {
    fn check_target(
        &self,
        exact_lease: &ConnectorControlPlanningPin,
        target: &ResolvedTableTarget,
        mutation: WriteMutation,
        context: ConnectorRequestContext,
    ) -> Result<(), String> {
        reject_if_iceberg_mv_table_with_planning_pin_and_context(
            self.0.as_ref(),
            exact_lease,
            target,
            mutation.into(),
            context,
        )
    }
    async fn check_target_async(
        &self,
        exact_lease: &ConnectorControlPlanningPin,
        target: &ResolvedTableTarget,
        mutation: WriteMutation,
        context: ConnectorRequestContext,
    ) -> Result<(), novarocks_query::session_error::QueryServiceError> {
        reject_if_iceberg_mv_table_with_planning_pin_and_context_async(
            self.0.as_ref(),
            exact_lease,
            target,
            mutation.into(),
            context,
        )
        .await
    }
    fn check_admitted(
        &self,
        exact_lease: &ConnectorControlPlanningPin,
        target: &ResolvedTableTarget,
        mutation: WriteMutation,
        metadata: &novarocks_connector_api::connector::ConnectorTableMetadata,
        context: ConnectorRequestContext,
    ) -> Result<(), novarocks_query::session_error::QueryServiceError> {
        reject_from_admitted_iceberg_table(exact_lease, target, mutation.into(), metadata, context)
    }
}
#[async_trait::async_trait]
impl novarocks_catalog::protection::TableProtection for PrivateTableProtection {
    fn check_alter(
        &self,
        pin: &ConnectorControlPlanningPin,
        target: &ResolvedTableTarget,
        context: ConnectorRequestContext,
    ) -> Result<(), IcebergMvMutationGuardError> {
        check_iceberg_mv_table_mutation(pin, target, IcebergMvUserMutation::AlterTable, context)
    }
    fn check_prepared_drop(
        &self,
        target: &ResolvedTableTarget,
        view: &novarocks_connector_api::connector::KeyedDocumentView,
    ) -> Result<(), IcebergMvMutationGuardError> {
        check_documents(target, IcebergMvUserMutation::DropTable, view)
    }
    fn check_drop(
        &self,
        pin: &ConnectorControlPlanningPin,
        target: &ResolvedTableTarget,
        context: ConnectorRequestContext,
    ) -> Result<(), IcebergMvMutationGuardError> {
        check_iceberg_mv_table_mutation(pin, target, IcebergMvUserMutation::DropTable, context)
    }
    async fn check_governed_alter(
        &self,
        pin: &ConnectorControlPlanningPin,
        target: &ResolvedTableTarget,
        context: ConnectorRequestContext,
        cpu: Arc<dyn novarocks_connector_api::connector::ConnectorMetadataCpuPort>,
    ) -> Result<(), novarocks_query::session_error::QueryServiceError> {
        guarded_iceberg_table_object_with_cpu(
            pin,
            target,
            IcebergMvUserMutation::AlterTable,
            context,
            cpu,
        )
        .await
        .map(drop)
    }
}

/// Preserve exact absence from the base-table binding for DROP TABLE.
pub fn check_iceberg_mv_table_mutation(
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
    let context =
        novarocks_query::preparation::request::context_for_planning_pin(exact_lease, context)?;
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
    let request = crate::domain::staged_create::keyed_request(
        &documents,
        identity,
        binding.object_id,
        context,
    );
    let view = match documents.observe_keyed_documents(request.clone()) {
        Ok(view) => view,
        Err(error) => return Err(format!("observe MV mutation guard: {error}").into()),
    };
    check_documents(target, mutation, &view)
}

fn check_documents(
    target: &ResolvedTableTarget,
    mutation: IcebergMvUserMutation,
    view: &novarocks_connector_api::connector::KeyedDocumentView,
) -> Result<(), IcebergMvMutationGuardError> {
    if novarocks_connector_api::connector::aggregate_state_storage_owner(&view.slots)
        .map_err(|error| format!("observe aggregate state ownership: {error}"))?
        .is_some()
    {
        return Err(private_state_denial(target).into());
    }
    if is_materialized_view_documents(view) {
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
pub async fn reject_if_iceberg_mv_table_with_planning_pin_and_context_async(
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
    let context =
        novarocks_query::preparation::request::context_for_planning_pin_typed(exact_lease, context)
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
pub async fn reject_if_iceberg_mv_table_with_governed_planning_pin_and_context_async(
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
pub async fn guarded_iceberg_table_object_with_cpu(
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
    let context =
        novarocks_query::preparation::request::context_for_planning_pin_typed(exact_lease, context)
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
    let request = crate::domain::staged_create::keyed_request(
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
pub fn reject_from_admitted_iceberg_table(
    exact_lease: &ConnectorControlPlanningPin,
    target: &ResolvedTableTarget,
    mutation: IcebergMvUserMutation,
    metadata: &novarocks_connector_api::connector::ConnectorTableMetadata,
    context: ConnectorRequestContext,
) -> Result<(), novarocks_query::session_error::QueryServiceError> {
    if target.connector_name.as_str() != "iceberg" {
        return Ok(());
    }
    let context =
        novarocks_query::preparation::request::context_for_planning_pin_typed(exact_lease, context)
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

pub struct MaintenanceProtection(
    pub Arc<dyn novarocks_connector_api::connector::MvStorageObservationPort>,
);
#[async_trait::async_trait]
impl novarocks_table_maintenance::kernel::MaintenanceProtection for MaintenanceProtection {
    async fn check(
        &self,
        pin: &ConnectorControlPlanningPin,
        target: &ResolvedTableTarget,
        context: ConnectorRequestContext,
    ) -> Result<(), novarocks_query::session_error::QueryServiceError> {
        reject_if_iceberg_mv_table_with_planning_pin_and_context_async(
            self.0.as_ref(),
            pin,
            target,
            IcebergMvUserMutation::Maintenance,
            context,
        )
        .await
    }
    async fn guarded_object(
        &self,
        pin: &ConnectorControlPlanningPin,
        target: &ResolvedTableTarget,
        context: ConnectorRequestContext,
        cpu: Arc<dyn novarocks_connector_api::connector::ConnectorMetadataCpuPort>,
    ) -> Result<Option<ConnectorTableObjectId>, novarocks_query::session_error::QueryServiceError>
    {
        guarded_iceberg_table_object_with_cpu(
            pin,
            target,
            IcebergMvUserMutation::Maintenance,
            context,
            cpu,
        )
        .await
    }
    fn connector_error(
        &self,
        error: novarocks_connector_types::ConnectorError,
    ) -> novarocks_query::session_error::QueryServiceError {
        super::application::connector_application_error(error)
    }
}
