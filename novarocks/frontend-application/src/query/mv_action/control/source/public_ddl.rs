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

use super::*;
use novarocks_failure_contract::connector_reason::CatalogDdlFailure;

impl ControlSource {
    pub(super) async fn prepare_public_view_ddl(
        &self,
        body: &mut Body,
        entrance: &ManagementEntrance,
        planning: ConnectorControlPlanningPin,
        action: &PublicMvDdl,
    ) -> Result<(), MvProviderFailure> {
        use novarocks_mv_application::management::PublicMvMutationKey;
        use novarocks_spi::connector::{
            ConnectorErrorKind, ConnectorInstanceId, ConnectorMaterializedViewMutation,
            ConnectorObjectKind, ConnectorOperationControl, ConnectorPropertyChange,
            ConnectorTableIdentity, ConnectorTableRequest, ConnectorTableResolution,
            ConnectorViewIdentity, ConnectorViewRequest,
        };
        let view = ConnectorViewIdentity {
            instance_id: planning.binding().descriptor().instance_id.clone(),
            namespace: self.target.namespace().into(),
            view: self.target.name().into(),
        };
        let destination = match action {
            PublicMvDdl::Rename { destination, .. } => {
                let instance_id = ConnectorInstanceId::parse(
                    destination
                        .catalog
                        .as_deref()
                        .ok_or_else(|| invalid("MV rename destination requires a catalog"))?,
                )
                .map_err(|error| shared(SharedFailureCause::new(error)))?;
                Some(ConnectorViewIdentity {
                    instance_id,
                    namespace: destination.database.as_str().into(),
                    view: destination.name.as_str().into(),
                })
            }
            _ => None,
        };
        let names = std::iter::once(PublicMvMutationKey::Name(view.clone()))
            .chain(destination.iter().cloned().map(PublicMvMutationKey::Name));
        body.public_mutation.push(
            entrance
                .acquire_public_mv_mutation(names, self.cancelled_or_refused(body.cancel.clone()))
                .await
                .map_err(|error| shared(SharedFailureCause::new(error)))?,
        );
        self.check_business_refusal()?;
        let context =
            crate::connector::context_for_planning_pin_typed(&planning, body.context.clone())
                .map_err(connector)?;
        context
            .original_operation_control()
            .check_active()
            .map_err(connector)?;
        let comment_column = matches!(action, PublicMvDdl::CommentColumn { .. });
        let current = match planning.binding().view_metadata() {
            Some(capability)
                if !comment_column
                    || capability
                        .view_capabilities(context.clone())
                        .await
                        .map_err(connector)?
                        .load =>
            {
                capability
                    .current_view(ConnectorViewRequest {
                        view: view.clone(),
                        context: context.clone(),
                    })
                    .await
                    .map_err(connector)?
            }
            _ if comment_column => None,
            _ => {
                return Err(connector(ConnectorError::new(
                    ConnectorErrorKind::Unsupported,
                    "Catalog does not support views",
                )));
            }
        };
        let current = match current {
            Some(current)
                if matches!(current.kind, ConnectorObjectKind::MaterializedView { .. }) =>
            {
                current
            }
            None if comment_column => {
                let PublicMvDdl::CommentColumn { column, value } = action else {
                    unreachable!();
                };
                let qualified = format!(
                    "{}.{}.{}",
                    view.instance_id.as_str(),
                    view.namespace,
                    view.view
                );
                let table = crate::connector::schema_creation::load_frontend_table_async(
                    planning.binding().metadata().as_ref(),
                    ConnectorTableRequest {
                        table: ConnectorTableIdentity {
                            instance_id: view.instance_id.clone(),
                            namespace: view.namespace.clone(),
                            table: view.view.clone(),
                        },
                        context: context.clone(),
                        resolution: ConnectorTableResolution::StrictBaseTable,
                    },
                )
                .await
                .map_err(|error| {
                    if error.kind() == ConnectorErrorKind::NotFound {
                        ddl_failure(CatalogDdlFailure::RelationNotFound(format!(
                            "Table does not exist: {qualified}"
                        )))
                    } else {
                        connector(error)
                    }
                })?;
                if table.schema().field_with_name(column).is_err() {
                    return Err(ddl_failure(CatalogDdlFailure::ColumnNotFound(format!(
                        "Column does not exist: {column}"
                    ))));
                }
                let value = value.as_ref().ok_or_else(|| {
                    connector(ConnectorError::new(
                        ConnectorErrorKind::Unsupported,
                        "COMMENT ON COLUMN IS NULL is not supported for tables",
                    ))
                })?;
                let ports = &body.input.ports;
                let target = crate::catalog_application::resolver::TargetBackend {
                    provider_id: planning.binding().descriptor().provider_id.clone(),
                    catalog: view.instance_id.as_str().to_owned(),
                    namespace: view.namespace.to_string(),
                    table: view.view.to_string(),
                };
                crate::mv::domain::iceberg_guard::reject_if_iceberg_mv_table_with_planning_pin_and_context_async(
                    ports.storage_observation(),
                    &planning,
                    ports.readiness(),
                    &target,
                    crate::mv::domain::iceberg_guard::IcebergMvUserMutation::AlterTable,
                    context,
                )
                .await
                .map_err(|error| {
                    error.failure_cause().cloned().map_or_else(|| invalid(error), shared)
                })?;
                body.operation = Some(ConnectorCatalogMutationOperation::AlterSchema {
                    table: ConnectorTableIdentity {
                        instance_id: view.instance_id,
                        namespace: view.namespace,
                        table: view.view,
                    },
                    changes: vec![
                        novarocks_spi::connector::ConnectorSchemaChange::SetColumnComment {
                            path: novarocks_spi::connector::ConnectorColumnPath {
                                segments: vec![column.clone()],
                            },
                            comment: value.clone(),
                        },
                    ],
                });
                return self.check_business_refusal();
            }
            other => {
                let object = if other.is_some() {
                    Some("view")
                } else {
                    match crate::connector::schema_creation::load_frontend_table_async(
                        planning.binding().metadata().as_ref(),
                        ConnectorTableRequest {
                            table: ConnectorTableIdentity {
                                instance_id: view.instance_id.clone(),
                                namespace: view.namespace.clone(),
                                table: view.view.clone(),
                            },
                            context: context.clone(),
                            resolution: ConnectorTableResolution::StrictBaseTable,
                        },
                    )
                    .await
                    {
                        Ok(_) => Some("table"),
                        Err(error) if error.kind() == ConnectorErrorKind::NotFound => None,
                        Err(error) => return Err(connector(error)),
                    }
                };
                if object.is_none()
                    && matches!(
                        action,
                        PublicMvDdl::Rename {
                            if_exists: true,
                            ..
                        }
                    )
                {
                    body.public_noop = true;
                    return Ok(());
                }
                let qualified = format!(
                    "{}.{}.{}",
                    view.instance_id.as_str(),
                    view.namespace,
                    view.view
                );
                let rename = matches!(action, PublicMvDdl::Rename { .. });
                let kind = if rename {
                    "Materialized View"
                } else {
                    "Materialized view"
                };
                let suggestion = object.map_or_else(String::new, |object| {
                    let command = object.to_ascii_uppercase();
                    let hint = if rename {
                        format!("ALTER {command} {qualified} RENAME TO ...")
                    } else {
                        format!("COMMENT ON {command} {qualified} IS ...")
                    };
                    format!(", but a {object} with that name exists. Did you mean {hint}?")
                });
                return Err(ddl_failure(CatalogDdlFailure::RelationNotFound(format!(
                    "{kind} '{qualified}' does not exist{suggestion}"
                ))));
            }
        };
        let catalog = planning
            .binding()
            .catalog_handle()
            .map_err(connector)?
            .clone();
        body.public_mutation.push(
            entrance
                .acquire_public_mv_mutation(
                    [PublicMvMutationKey::View {
                        catalog,
                        uuid: current.version.uuid,
                    }],
                    self.cancelled_or_refused(body.cancel.clone()),
                )
                .await
                .map_err(|error| shared(SharedFailureCause::new(error)))?,
        );
        self.check_business_refusal()?;
        let expected_uuid = current.version.uuid;
        let operation = match action {
            PublicMvDdl::Rename { .. } => {
                let target = destination.expect("qualified MV rename destination");
                let target_pin = if target.instance_id == view.instance_id {
                    planning.clone()
                } else {
                    novarocks_spi::connector::ConnectorControlResolver::acquire_current(
                        body.input.ports.connector_control(),
                        &target.instance_id,
                    )
                    .map_err(|error| {
                        if error.kind() == ConnectorErrorKind::NotFound {
                            ddl_failure(CatalogDdlFailure::CatalogNotFound(format!(
                                "Target catalog '{}' not found",
                                target.instance_id.as_str()
                            )))
                        } else {
                            connector(error)
                        }
                    })?
                };
                let target_context = crate::connector::context_for_planning_pin_typed(
                    &target_pin,
                    body.context.clone(),
                )
                .map_err(connector)?;
                let existing_view = match target_pin.binding().view_metadata() {
                    Some(capability) => capability
                        .current_view(ConnectorViewRequest {
                            view: target.clone(),
                            context: target_context.clone(),
                        })
                        .await
                        .map_err(connector)?,
                    None => None,
                };
                let qualified = format!(
                    "{}.{}.{}",
                    target.instance_id.as_str(),
                    target.namespace,
                    target.view
                );
                if let Some(existing) = existing_view {
                    let detail = match existing.kind {
                        ConnectorObjectKind::MaterializedView { .. } => {
                            format!("Target materialized view '{qualified}' already exists")
                        }
                        _ => format!(
                            "Target materialized view '{qualified}' does not exist, but a view with that name exists."
                        ),
                    };
                    return Err(ddl_failure(CatalogDdlFailure::RelationAlreadyExists(
                        detail,
                    )));
                }
                match crate::connector::schema_creation::load_frontend_table_async(
                    target_pin.binding().metadata().as_ref(),
                    ConnectorTableRequest {
                        table: ConnectorTableIdentity {
                            instance_id: target.instance_id.clone(),
                            namespace: target.namespace.clone(),
                            table: target.view.clone(),
                        },
                        context: target_context,
                        resolution: ConnectorTableResolution::StrictBaseTable,
                    },
                )
                .await
                {
                    Ok(_) => {
                        return Err(ddl_failure(CatalogDdlFailure::RelationAlreadyExists(
                            format!(
                                "Target materialized view '{qualified}' does not exist, but a table with that name exists."
                            ),
                        )));
                    }
                    Err(error) if error.kind() == ConnectorErrorKind::NotFound => {}
                    Err(error) => return Err(connector(error)),
                }
                if target.instance_id != view.instance_id {
                    return Err(ddl_failure(CatalogDdlFailure::NotSupported(
                        "Materialized View rename across catalogs is not supported".into(),
                    )));
                }
                if target.namespace != view.namespace {
                    return Err(ddl_failure(CatalogDdlFailure::NotSupported(
                        "Cross-schema materialized view renames are not supported".into(),
                    )));
                }
                ConnectorMaterializedViewMutation::Rename {
                    view,
                    expected_uuid,
                    target,
                }
            }
            PublicMvDdl::Comment { value } => {
                let key = Arc::from("comment");
                let change = match value {
                    Some(value) => ConnectorPropertyChange::Set {
                        key,
                        value: value.clone(),
                    },
                    None => ConnectorPropertyChange::Unset {
                        key,
                        if_exists: true,
                    },
                };
                ConnectorMaterializedViewMutation::PatchProperties {
                    view,
                    expected_uuid,
                    changes: vec![change],
                }
            }
            PublicMvDdl::CommentColumn { column, value } => {
                ConnectorMaterializedViewMutation::SetColumnComment {
                    view,
                    expected_uuid,
                    column: column.clone(),
                    comment: value.clone(),
                }
            }
        };
        body.operation = Some(ConnectorCatalogMutationOperation::MaterializedView(
            operation,
        ));
        self.check_business_refusal()
    }

    pub(in crate::query::mv_action::control) fn public_noop(&self) -> bool {
        self.loan().public_noop
    }
}
