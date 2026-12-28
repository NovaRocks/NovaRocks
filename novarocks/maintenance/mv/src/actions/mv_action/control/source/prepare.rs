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
use novarocks_connector_api::connector::ConnectorControlResolver;
use novarocks_connector_types::CatalogName;

impl ControlSource {
    pub(super) async fn prepare(&self, body: &mut Body) -> Result<(), MvConnectorFailure> {
        self.check_business_refusal()?;
        if body.cancel.reason().is_some() {
            return Err(invalid("MV control cancelled before preparation"));
        }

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
        let selected_catalog_name = CatalogName::parse(
            self.target
                .catalog()
                .ok_or_else(|| invalid("MV control requires current Iceberg catalog context"))?,
        )
        .map_err(|error| shared(SharedFailureCause::new(error)))?;
        let planning = ConnectorControlResolver::acquire_current(
            body.input.ports.connector_control(),
            &selected_catalog_name,
        )
        .map_err(connector)?;
        if let MvControlRequest::Alter { statement, .. } = &self.request
            && let MvAlterAction::Storage { owner, .. } = &statement.action
            && (owner.catalog_name != planning.binding().descriptor().catalog_name
                || owner.incarnation != planning.binding().incarnation())
        {
            return Err(MvConnectorFailure::new(
                MvConnectorFailureKind::TargetReplaced,
                "MV storage property scope belongs to a different connector generation",
            ));
        }
        body.planning = Some(planning.clone());
        if let MvControlRequest::PublicView { action, .. } = &self.request {
            return self.prepare_public_view_ddl(body, planning, action).await;
        }
        match &self.request {
            MvControlRequest::Drop { statement, .. } => {
                self.prepare_public_drop(body, &planning, statement.if_exists)
                    .await
            }
            MvControlRequest::Alter { statement, .. } => {
                self.prepare_public_storage_alter(body, &planning, statement)
                    .await
            }
            MvControlRequest::PublicView { .. } => unreachable!("public view DDL was prepared"),
            #[cfg(novarocks_dev_controls)]
            MvControlRequest::DocumentExpiry { .. } => unreachable!("document expiry was prepared"),
        }
    }
}
impl ControlSource {
    async fn prepare_public_storage_alter(
        &self,
        body: &mut Body,
        planning: &ConnectorControlPlanningPin,
        statement: &crate::domain::application::MvAlterStatement,
    ) -> Result<(), MvConnectorFailure> {
        use crate::domain::lake_rebuild::current_from_storage_documents;
        use crate::storage::NamedViewStorage;
        use crate::storage::observe_public_view_storage;
        use novarocks_catalog::query_catalog::relation::observe_public_view;
        use novarocks_connector_types::ConnectorErrorKind;
        use novarocks_connector_types::{ConnectorObjectKind, ConnectorViewIdentity};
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
            catalog_name: planning.binding().descriptor().catalog_name.clone(),
            namespace: self.target.namespace().into(),
            view: self.target.name().into(),
        };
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
                        planning.binding().descriptor().catalog_name.as_str(),
                        self.target.namespace(),
                        self.target.name()
                    ),
                ))
            })?;
        let NamedViewStorage::Managed {
            original,
            documents,
        } = observe_public_view_storage(planning, &public, body.context.clone(), None)
            .await
            .map_err(document_failure)?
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
        .map_err(document_failure)?;
        body.input
            .activity
            .protect(&current.view.table, &current.view.object_id);
        self.check_business_refusal()?;
        let mv_scope = if properties
            .iter()
            .any(|(name, _)| name.as_ref() == "data_location")
        {
            let scope = crate::domain::maintenance::storage_scope(
                planning,
                &public,
                &current.view,
                body.context.clone(),
                &body.input.activity,
            )
            .await
            .map_err(document_failure)?;
            Some(Box::new(scope))
        } else {
            None
        };
        body.exact_management_target = Some(current.management_target.clone());
        body.public_view = Some(public);
        body.operation = Some(ConnectorCatalogMutationOperation::SetTableProperties {
            table: current.view.table,
            properties: Arc::clone(properties),
            mv_scope,
            expected_mv: Some((current.view.object_id, current.view.metadata_version)),
        });
        Ok(())
    }
}
