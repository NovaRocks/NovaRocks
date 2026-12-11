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

//! Finite document expiry prepares one mutation in the original control Action.

use super::*;
use crate::catalog_application::query_catalog::relation::{
    NamedViewStorage, observe_public_view, observe_public_view_storage,
};
use crate::mv::domain::{
    document_expiry::{plan_remove_snapshots, snapshots_by_id},
    lake_rebuild::current_from_storage_documents,
};
use novarocks_connector_api::connector::{
    ConnectorControlResolver, ConnectorDocumentManagementAdmissionRequest,
    ConnectorDocumentManagementOperation, ConnectorOperationControl,
    KeyedDocumentObservationRequest, KeyedExpiry, KeyedMutation, KeyedMutationIntent,
};
use novarocks_connector_types::ConnectorInstanceId;
use novarocks_connector_types::{ConnectorCurrentView, ConnectorViewIdentity};
use novarocks_failure_types::BoundedDetail;
use novarocks_mv::{
    management::{EffectScope, ManagementRequest},
    persistence::{
        documents::MvDocumentError, keyed_documents::resolve_current_view_documents_with_history,
    },
};
use novarocks_sql::planning::mv::SqlMvTarget;

impl ControlSource {
    pub(super) async fn prepare_document_expiry(
        &self,
        body: &mut Body,
        target: &SqlMvTarget,
        keep_last: usize,
        token: &str,
    ) -> Result<(), MvProviderFailure> {
        let catalog_name = target
            .catalog
            .as_deref()
            .ok_or_else(|| invalid("MV document expiry requires a catalog"))?;
        // Claim the exact authored target before performing any Provider work.
        let mut claim = body
            .input
            .ports
            .readiness()
            .test_controls()
            .ok_or_else(|| invalid("MV document expiry requires an active finite test grant"))?
            .claim_document_expiry(catalog_name, &target.database, &target.name, token)
            .map_err(invalid)?;
        let instance = ConnectorInstanceId::parse(catalog_name)
            .map_err(|e| shared(SharedFailureCause::new(e)))?;
        let identity = ConnectorViewIdentity {
            instance_id: instance.clone(),
            namespace: Arc::from(target.database.as_str()),
            view: Arc::from(target.name.as_str()),
        };
        let planning = ConnectorControlResolver::acquire_current(
            body.input.ports.connector_control(),
            &instance,
        )
        .map_err(connector)?;
        let catalog = planning
            .binding()
            .catalog_handle()
            .map_err(connector)?
            .clone();
        let metadata_cpu = CurrentProjectionMetadataCpu::business(
            self.cpu.clone(),
            self.root.clone(),
            self.window.clone(),
            body.cancel.clone(),
            self.runtime.clone(),
            self.wake.clone(),
        );
        let context = body.context.clone().with_metadata_cpu(
            metadata_cpu
                .port_for(&planning)
                .map_err(|error| shared(SharedFailureCause::new(error)))?,
        );
        let public = observe(&planning, &identity, context.clone()).await?;
        let NamedViewStorage::Managed {
            original,
            documents,
        } = observe_public_view_storage(&planning, &public, context.clone(), None)
            .await
            .map_err(document_failure)?
        else {
            return Err(invalid(
                "MV document expiry requires a managed public View and storage table",
            ));
        };
        let initial = current_from_storage_documents(
            &planning,
            &original,
            *documents,
            &public,
            context.clone(),
        )
        .map_err(document_failure)?;
        let documents = planning
            .derive_document_storage_lease()
            .map_err(connector)?;
        let entrance = body.input.ports.management_entrance().map_err(invalid)?;
        let runtime = planning.control_runtime_id();
        let dependencies = initial.management_dependencies(runtime);
        entrance.bind_named_current(&initial, runtime);
        let table = initial.view.table.clone();
        let object_id = initial.view.object_id.clone();
        let request = ManagementRequest::try_new(
            catalog.clone(),
            table.clone(),
            Some(object_id.clone()),
            ConnectorDocumentManagementOperation::SingleTargetUpdate,
            Some(dependencies.clone()),
            EffectScope::CATALOG_COMMIT,
        )
        .map_err(invalid)?;
        let admission = entrance
            .acquire_async(request, async {
                tokio::select! {
                    _ = self.cancelled_or_refused(body.cancel.clone()) => {},
                    _ = context.stop().stopped() => {},
                    _ = tokio::time::sleep_until(context.deadline().into()) => {},
                    _ = claim.closed() => {},
                }
            })
            .await;
        context
            .original_operation_control()
            .check_active()
            .map_err(connector)?;
        self.check_business_refusal()?;
        claim.ensure_active(&context).map_err(invalid)?;
        body.management = Some(admission.map_err(invalid)?);

        // FIFO admission can outlive another writer. Re-observe the exact
        // public version and capture the full history in a fresh request.
        let context = context.after_external_effect();
        if observe(&planning, &identity, context.clone()).await? != public {
            return Err(invalid(
                "MV document expiry public view changed during admission",
            ));
        }
        let full = documents
            .observe_full_keyed_documents_async(KeyedDocumentObservationRequest {
                owner: documents.owner().clone(),
                catalog_handle: catalog.clone(),
                target: table.clone(),
                object_id: object_id.clone(),
                context: context.clone(),
            })
            .await
            .map_err(|error| document_failure(error.into()))?;
        let snapshots = snapshots_by_id(&full.snapshots).map_err(invalid)?;
        let observed = resolve_current_view_documents_with_history(
            full.current.clone(),
            catalog.clone(),
            &public,
            |snapshot| Ok(snapshots.get(&snapshot).copied().cloned()),
        )
        .map_err(document_failure)?;
        if observed.management_target != initial.management_target
            || observed.management_dependencies(runtime) != dependencies
        {
            return Err(invalid(
                "MV document expiry target or dependencies changed during admission",
            ));
        }
        let remove_snapshots = plan_remove_snapshots(
            &snapshots,
            &full.refs,
            full.current.current_snapshot,
            keep_last,
            &observed.publication_snapshot_path,
        )
        .map_err(invalid)?;
        let operation_id = ConnectorMutationOperationId::from_bytes(*self.operation.as_bytes());
        let admission = documents
            .admit_management(
                ConnectorDocumentManagementAdmissionRequest::try_new(
                    documents.owner().clone(),
                    catalog,
                    operation_id,
                    table,
                    Some(object_id),
                    ConnectorDocumentManagementOperation::SingleTargetUpdate,
                    context.clone(),
                )
                .map_err(connector)?,
            )
            .map_err(connector)?;
        let intent = KeyedMutationIntent {
            admission,
            expected_metadata: full.current.metadata_version.clone(),
            expected_snapshot: full.current.current_snapshot,
            mutation: KeyedMutation::Expiry(KeyedExpiry {
                observation: full.token,
                remove_snapshots,
            }),
        };
        intent
            .validate_for(documents.owner(), operation_id)
            .map_err(connector)?;

        let intervention = claim.after_planning(&context).await;
        context
            .original_operation_control()
            .check_active()
            .map_err(connector)?;
        self.check_business_refusal()?;
        intervention.map_err(invalid)?;
        if observe(
            &planning,
            &identity,
            context.clone().after_external_effect(),
        )
        .await?
            != public
        {
            return Err(invalid(
                "MV document expiry public view changed after planning",
            ));
        }
        body.context = context;
        body.planning = Some(planning);
        body.public_view = Some(public);
        body.exact_management_target = Some(observed.management_target);
        body.operation = Some(ConnectorCatalogMutationOperation::KeyedDocuments { intent });
        body.document_expiry_claim = Some(claim);
        Ok(())
    }
}

async fn observe(
    planning: &ConnectorControlPlanningPin,
    identity: &ConnectorViewIdentity,
    context: ConnectorRequestContext,
) -> Result<ConnectorCurrentView, MvProviderFailure> {
    observe_public_view(planning, identity.clone(), context, None)
        .await
        .map_err(connector)?
        .ok_or_else(|| invalid("MV document expiry public view does not exist"))
}

fn document_failure(error: MvDocumentError) -> MvProviderFailure {
    projection_failure(error.into())
}

pub(super) fn uncommitted(
    failure: ConnectorMutationFailure,
    cleanup: &ExternalMutationFinalization,
) -> MvProviderFailure {
    let detail = crate::connector::mutation::known_uncommitted_message(&failure, cleanup);
    let detail = format!("MV document expiry did not commit: {detail}");
    let cause =
        SharedFailureCause::from_bounded_detail(failure, BoundedDetail::truncating(&detail));
    MvProviderFailure::new(MvProviderFailureKind::KnownUncommitted, detail)
        .with_original_failure(cause)
}

#[cfg(test)]
mod tests {
    use super::*;
    use novarocks_connector_api::connector::ConnectorMutationFailureKind;

    #[test]
    fn document_expiry_uncommitted_keeps_the_primary_conflict_and_cleanup_detail() {
        let conflict = ConnectorMutationFailure::new(
            ConnectorMutationFailureKind::Conflict,
            "the admitted main snapshot changed",
        );
        let cleanup = ExternalMutationFinalization::Failed(ConnectorMutationFailure::new(
            ConnectorMutationFailureKind::Unavailable,
            "object cleanup is unavailable",
        ));
        let refusal = uncommitted(conflict.clone(), &cleanup);
        let service = crate::query::mv_action::step::product_failure(refusal.into_product_error())
            .service
            .attach_external_effect_disposition(
                StatementExternalEffectDisposition::KnownUncommitted,
            );
        assert_eq!(
            service
                .failure_cause()
                .unwrap()
                .downcast_ref::<ConnectorMutationFailure>(),
            Some(&conflict)
        );
        assert!(
            service
                .message()
                .contains("MV document expiry did not commit")
        );
        assert!(service.message().contains("artifact cleanup failed"));
    }
}
