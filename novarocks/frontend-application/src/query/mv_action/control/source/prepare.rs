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

//! Domain preparation borrows the original control Body, never a replacement Root.
use super::*;
use novarocks_mv_application::{
    management::{
        EffectIdentity, EffectResponsibility, EffectScope, ManagementAdmissionError,
        ManagementRequest,
    },
    persistence::documents::MvDocumentError,
};
use novarocks_spi::connector::{
    ConnectorControlResolver, ConnectorDocumentManagementAdmissionRequest,
    ConnectorDocumentManagementOperation, ConnectorInstanceId, ConnectorTableIdentity,
    ConnectorTableObjectCaptureRequest, ConnectorTableObjectSelector, ConnectorTableResolution,
};

impl ControlSource {
    pub(super) async fn prepare(&self, body: &mut Body) -> Result<(), MvProviderFailure> {
        self.check_business_refusal()?;
        let product = body.input.product.clone();
        let cancelled = body.cancel.clone();
        let mut waiting = Box::pin(product.acquire_foreground_async(
            self.target.clone(),
            self.request.owner(),
            self.cancelled_or_refused(cancelled),
        ));
        body.activity = Some(waiting.as_mut().await);
        drop(waiting);
        self.check_business_refusal()?;
        if let Some(Err(error)) = &body.activity {
            return Err(MvProviderFailure::new(
                MvProviderFailureKind::Unavailable,
                format!("MV control activity admission: {error:?}"),
            ));
        }
        let entrance = body
            .input
            .ports
            .management_entrance()
            .map_err(invalid)?
            .clone();
        let dropping = matches!(&self.request, MvControlRequest::Drop { .. });
        let readiness = body.input.ports.readiness().clone();
        let ready = readiness.in_requests(self.requests.clone());
        let instance = ConnectorInstanceId::parse(
            self.target
                .catalog()
                .ok_or_else(|| invalid("MV control requires current Iceberg catalog context"))?,
        )
        .map_err(|error| shared(SharedFailureCause::new(error)))?;
        let planning = ConnectorControlResolver::acquire_current(
            body.input.ports.connector_control(),
            &instance,
        )
        .map_err(connector)?;
        if let MvControlRequest::Alter { statement, .. } = &self.request
            && let MvAlterAction::Storage { owner, .. } = &statement.action
            && (owner.instance_id != planning.binding().descriptor().instance_id
                || owner.incarnation != planning.binding().incarnation())
        {
            return Err(MvProviderFailure::new(
                MvProviderFailureKind::TargetReplaced,
                "MV storage property scope belongs to a different connector generation",
            ));
        }
        body.planning = Some(planning.clone());
        if let MvControlRequest::PublicView { action, .. } = &self.request {
            return self
                .prepare_public_view_ddl(body, &entrance, planning, action)
                .await;
        }
        if let MvControlRequest::Drop { statement, .. } = &self.request
            && self
                .prepare_public_drop(body, &entrance, &planning, statement.if_exists)
                .await?
        {
            return Ok(());
        }
        if let MvControlRequest::Alter { statement, .. } = &self.request {
            return self
                .prepare_public_storage_alter(body, &entrance, &planning, statement)
                .await;
        }
        let table = ConnectorTableIdentity {
            instance_id: instance,
            namespace: Arc::from(self.target.namespace()),
            table: Arc::from(self.target.name()),
        };
        let name_catalog = planning.binding().catalog_handle().map_err(connector)?;
        let unresolved_drop = dropping
            .then(|| entrance.unresolved_named_drop(name_catalog, &table))
            .flatten();
        use crate::mv::domain::staged_create::CaptureFailure;
        let captured = self
            .capture
            .capture(
                &planning,
                &body.factory,
                ConnectorTableObjectCaptureRequest {
                    table: table.clone(),
                    resolution: ConnectorTableResolution::StrictBaseTable,
                    selector: ConnectorTableObjectSelector::Current,
                    context: body.context.clone(),
                },
            )
            .await;
        body.binding = Some(match captured {
            Ok(binding) => binding,
            Err(CaptureFailure::Provider(error))
                if error.kind() == novarocks_spi::connector::ConnectorErrorKind::NotFound
                    && dropping =>
            {
                if let Some(effect) = unresolved_drop {
                    entrance.observe_named_drop_absence(name_catalog, &table, effect);
                }
                entrance
                    .check_name_isolation(&table)
                    .map_err(management_failure)?;
                self.check_business_refusal()?;
                if matches!(&self.request, MvControlRequest::Drop { statement, .. } if statement.if_exists)
                {
                    body.drop_readiness = Some(MvKeyedDropReadiness::AlreadyAbsent);
                    return Ok(());
                }
                return Err(super::public_drop::drop_mv_not_found(&self.target, None));
            }
            Err(error) => {
                return Err({
                    let error = error.into_application();
                    let mut result = invalid(error.to_string());
                    if let Some(cause) = error.original_failure() {
                        result = result.with_original_failure(cause.clone())
                    }
                    result
                });
            }
        });
        let binding = body.binding.as_ref().unwrap().clone();
        if binding.metadata.identity != table {
            return Err(invalid("MV provider bound a different control target"));
        }
        let documents = planning
            .derive_document_storage_lease()
            .map_err(connector)?;
        body.documents = Some(documents.clone());
        let request = crate::mv::domain::staged_create::keyed_request(
            &documents,
            table.clone(),
            binding.object_id.clone(),
            body.context.clone(),
        );
        body.keyed_request = Some(request.clone());
        match &self.request {
            MvControlRequest::PublicView { .. } | MvControlRequest::Alter { .. } => {
                unreachable!("public MV DDL returned at planning")
            }
            MvControlRequest::Drop { .. } => {
                entrance.observe_named_replacement(name_catalog, &table, &binding.object_id);
                entrance
                    .check_name_isolation(&table)
                    .map_err(management_failure)?;
                let first = match entrance
                    .observe_named_drop(&documents, request.clone(), true)
                    .await
                {
                    Ok(first) => first,
                    Err(MvDocumentError::NotMaterializedView) => {
                        return Err(super::public_drop::drop_mv_not_found(
                            &self.target,
                            Some(novarocks_spi::connector::ConnectorObjectKind::Table),
                        ));
                    }
                    Err(error) => return Err(document(error)),
                };
                let cancellation = body.cancel.clone();
                let mut waiting = Box::pin(
                    entrance
                        .acquire_async(first.request(), self.cancelled_or_refused(cancellation)),
                );
                match waiting.as_mut().await {
                    Ok(lease) => body.management = Some(lease),
                    Err(error) => body.management_failure = Some(management_failure(error)),
                }
                drop(waiting);
                self.check_business_refusal()?;
                if let Some(error) = &body.management_failure {
                    return Err(error.clone());
                }
                let second = entrance
                    .observe_named_drop(&documents, request, false)
                    .await
                    .map_err(document)?;
                if !first.matches(&second) {
                    return Err(MvProviderFailure::new(
                        MvProviderFailureKind::TargetReplaced,
                        "MV DROP target changed before dispatch admission",
                    ));
                }
                body.exact_management_target = Some(second.target().clone());
                body.aggregate_state = second.aggregate_state().cloned();
                let mut prepared =
                    Box::pin(ready.prepare_named_drop(self.request.target(), &second));
                let raw = prepared.as_mut().await;
                match raw {
                    Ok(value) => body.drop_readiness = Some(value),
                    Err(error) => body.preparation_failure = Some(projection_failure(error)),
                }
                drop(prepared);
                self.check_business_refusal()?;
                if let Some(error) = &body.preparation_failure {
                    return Err(error.clone());
                }
                body.drop_readiness =
                    Some(crate::mv::domain::iceberg_refresh::validate_drop_readiness(
                        body.drop_readiness.take().unwrap(),
                        Some(&binding.object_id),
                    )?);
                let admission = documents
                    .admit_management(
                        ConnectorDocumentManagementAdmissionRequest::try_new(
                            documents.owner().clone(),
                            documents.catalog_handle().clone(),
                            ConnectorMutationOperationId::from_bytes(*self.operation.as_bytes()),
                            binding.metadata.identity.clone(),
                            Some(binding.object_id.clone()),
                            ConnectorDocumentManagementOperation::Drop,
                            body.context.clone(),
                        )
                        .map_err(connector)?,
                    )
                    .map_err(connector)?;
                body.operation = Some(ConnectorCatalogMutationOperation::DropTable {
                    table,
                    policy: novarocks_spi::connector::DropPolicy::FailIfMissing,
                    data_disposition:
                        novarocks_spi::connector::ConnectorDropTableDataDisposition::Purge,
                    managed: Some(novarocks_spi::connector::ConnectorManagedDropFence {
                        admission,
                        expected_metadata: second.metadata_version().clone(),
                    }),
                });
            }
        }
        self.check_business_refusal()
    }
    pub(super) fn mark_dispatched(&self, body: &mut Body) -> Result<(), MvProviderFailure> {
        if body.management_marked {
            return Ok(());
        }
        let Some(management) = body.management.as_mut() else {
            return Ok(());
        };
        let entrance = body.input.ports.management_entrance().map_err(invalid)?;
        let operation_id = ConnectorMutationOperationId::from_bytes(*self.operation.as_bytes());
        management
            .mark_dispatched(EffectResponsibility::new(
                EffectIdentity::from_bytes(operation_id.to_bytes()),
                body.exact_management_target.as_ref().unwrap().clone(),
                entrance.incarnation().clone(),
                if matches!(self.request, MvControlRequest::Drop { .. }) {
                    EffectScope::CATALOG_AND_OBJECT_DELETION
                } else {
                    EffectScope::CATALOG_COMMIT
                },
                crate::mv::domain::staged_create::now_management_timestamp().map_err(invalid)?,
            ))
            .map_err(invalid)?;
        body.management_marked = true;
        Ok(())
    }
    pub(in crate::query::mv_action::control) fn finish_management(
        &self,
    ) -> Result<(), MvProviderFailure> {
        let mut foreign = Foreign {
            source: self,
            normal: false,
        };
        let result = (|| {
            let mut body = self.loan();
            if let Some(result) = &body.management_terminal {
                return result.clone();
            }
            if !body.management_marked {
                return Ok(());
            }
            let disposition = match self.external_effect_disposition() {
                Some(StatementExternalEffectDisposition::KnownCommitted) => {
                    EffectDisposition::KnownCommitted
                }
                Some(StatementExternalEffectDisposition::CommitUnknown) => {
                    EffectDisposition::CommitUnknown
                }
                _ => EffectDisposition::KnownUncommitted,
            };
            let result = if matches!(self.request, MvControlRequest::Drop { .. }) {
                body.management
                    .take()
                    .unwrap()
                    .record_drop_terminal(disposition)
                    .map_err(invalid)
            } else {
                body.management
                    .as_mut()
                    .unwrap()
                    .record_terminal_in_place(disposition)
                    .map_err(invalid)
            };
            body.management_terminal = Some(result.clone());
            result
        })();
        foreign.normal = true;
        result
    }
}
fn management_failure(error: ManagementAdmissionError) -> MvProviderFailure {
    if error.is_retryable_name_admission() {
        shared(SharedFailureCause::new(error))
    } else {
        invalid(error)
    }
}
fn document(error: MvDocumentError) -> MvProviderFailure {
    projection_failure(error.into())
}

impl ControlSource {
    async fn prepare_public_storage_alter(
        &self,
        body: &mut Body,
        entrance: &ManagementEntrance,
        planning: &ConnectorControlPlanningPin,
        statement: &crate::mv::domain::application::MvAlterStatement,
    ) -> Result<(), MvProviderFailure> {
        use crate::catalog_application::query_catalog::relation::{
            NamedViewStorage, observe_public_view, observe_public_view_storage,
        };
        use novarocks_mv_application::management::PublicMvMutationKey;
        use novarocks_mv_application::persistence::keyed_documents::resolve_current_view_documents;
        use novarocks_spi::connector::{
            ConnectorErrorKind, ConnectorObjectKind, ConnectorViewIdentity,
        };
        let MvAlterAction::Storage { properties, .. } = &statement.action;
        if properties
            .iter()
            .any(|(name, _)| name.as_ref() == "partitioning")
        {
            return Err(invalid(
                "MV partitioning requires its original data-producing step",
            ));
        }
        let identity = ConnectorViewIdentity {
            instance_id: planning.binding().descriptor().instance_id.clone(),
            namespace: self.target.namespace().into(),
            view: self.target.name().into(),
        };
        body.public_mutation.push(
            entrance
                .acquire_public_mv_mutation(
                    [PublicMvMutationKey::Name(identity.clone())],
                    self.cancelled_or_refused(body.cancel.clone()),
                )
                .await
                .map_err(management_failure)?,
        );
        self.check_business_refusal()?;
        let public = observe_public_view(planning, identity, body.context.clone(), None)
            .await
            .map_err(connector)?
            .filter(|public| matches!(public.kind, ConnectorObjectKind::MaterializedView { .. }))
            .ok_or_else(|| {
                connector(ConnectorError::new(
                    ConnectorErrorKind::NotFound,
                    format!(
                        "Materialized view '{}.{}.{}' does not exist",
                        planning.binding().descriptor().instance_id.as_str(),
                        self.target.namespace(),
                        self.target.name()
                    ),
                ))
            })?;
        let catalog = planning
            .binding()
            .catalog_handle()
            .map_err(connector)?
            .clone();
        body.public_mutation.push(
            entrance
                .acquire_public_mv_mutation(
                    [PublicMvMutationKey::View {
                        catalog: catalog.clone(),
                        uuid: public.version.uuid,
                    }],
                    self.cancelled_or_refused(body.cancel.clone()),
                )
                .await
                .map_err(management_failure)?,
        );
        let NamedViewStorage::Managed { documents, .. } =
            observe_public_view_storage(planning, &public, body.context.clone(), None)
                .await
                .map_err(document)?
        else {
            return Err(connector(ConnectorError::new(
                ConnectorErrorKind::Unsupported,
                "Materialized view storage properties require exact NovaRocks-managed storage",
            )));
        };
        let current = resolve_current_view_documents(*documents, catalog.clone(), &public)
            .map_err(document)?;
        let runtime = planning.control_runtime_id();
        let dependencies = current.management_dependencies(runtime);
        entrance.bind_named_current(&current, runtime);
        let admission = ManagementRequest::try_new(
            catalog,
            current.view.table.clone(),
            Some(current.view.object_id.clone()),
            ConnectorDocumentManagementOperation::SingleTargetUpdate,
            Some(dependencies),
            EffectScope::CATALOG_COMMIT,
        )
        .map_err(management_failure)?;
        body.management = Some(
            entrance
                .acquire_async(admission, self.cancelled_or_refused(body.cancel.clone()))
                .await
                .map_err(management_failure)?,
        );
        self.check_business_refusal()?;
        body.exact_management_target = Some(current.management_target.clone());
        body.public_view = Some(public);
        body.operation = Some(ConnectorCatalogMutationOperation::SetTableProperties {
            table: current.view.table,
            properties: Arc::clone(properties),
            expected_mv: Some((current.view.object_id, current.view.metadata_version)),
        });
        Ok(())
    }
}
