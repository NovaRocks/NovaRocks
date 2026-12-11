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
use novarocks_mv::management::{
    EffectIdentity, EffectResponsibility, EffectScope, ManagementAdmissionError, ManagementRequest,
};
use novarocks_connector_api::connector::{ConnectorControlResolver, ConnectorDocumentManagementOperation};
use novarocks_connector_types::ConnectorInstanceId;

impl ControlSource {
    pub(super) async fn prepare(&self, body: &mut Body) -> Result<(), MvProviderFailure> {
        self.check_business_refusal()?;
        #[cfg(novarocks_dev_controls)]
        if let MvControlRequest::DocumentExpiry {
            target,
            keep_last,
            token,
        } = &self.request
        {
            return self
                .prepare_document_expiry(body, target, *keep_last, token)
                .await;
        }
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
        match &self.request {
            MvControlRequest::Drop { statement, .. } => {
                self.prepare_public_drop(body, &entrance, &planning, statement.if_exists)
                    .await
            }
            MvControlRequest::Alter { statement, .. } => {
                self.prepare_public_storage_alter(body, &entrance, &planning, statement)
                    .await
            }
            MvControlRequest::PublicView { .. } => unreachable!("public view DDL was prepared"),
            #[cfg(novarocks_dev_controls)]
            MvControlRequest::DocumentExpiry { .. } => unreachable!("document expiry was prepared"),
        }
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
                EffectScope::CATALOG_COMMIT,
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
            let result = body
                .management
                .as_mut()
                .expect("dispatched MV management obligation")
                .record_terminal_in_place(disposition)
                .map_err(invalid);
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
        use crate::mv::domain::lake_rebuild::current_from_storage_documents;
        use novarocks_mv::management::PublicMvMutationKey;
        use novarocks_connector_types::ConnectorErrorKind;
        use novarocks_connector_api::connector::{ConnectorObjectKind, ConnectorViewIdentity};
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
        let NamedViewStorage::Managed {
            original,
            documents,
        } = observe_public_view_storage(planning, &public, body.context.clone(), None)
            .await
            .map_err(|error| projection_failure(error.into()))?
        else {
            return Err(connector(ConnectorError::new(
                ConnectorErrorKind::Unsupported,
                "Materialized view storage properties require exact NovaRocks-managed storage",
            )));
        };
        let current = current_from_storage_documents(
            planning,
            &original,
            *documents,
            &public,
            body.context.clone(),
        )
        .map_err(|error| projection_failure(error.into()))?;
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
