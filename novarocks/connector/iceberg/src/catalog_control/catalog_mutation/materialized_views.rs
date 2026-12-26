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

//! Version and name mutations of Iceberg materialized views.

use super::async_existing::{Original, publish_catalog_request};
use super::*;
use crate::catalog::catalog_request::{CatalogPublicationRequest, FrozenCatalogPublication};
use crate::catalog::publication_send::{PreparationFailure, PreparationResult};
use crate::catalog::view_request::{self, ValidatedViewReplace};
use crate::catalog_control::views::current;
use crate::commit::attempt::observation::PublicationReceipts;
use crate::rest_protocol::endpoints::LoadedViewDocument;
use crate::rest_protocol::mutation::CommitViewRequest;
use crate::rest_protocol::view_metadata::{ViewMetadata, ViewObjectKind};
use novarocks_connector_api::connector::{
    ConnectorCatalogMutationReceiving, ConnectorViewMetadata, ConnectorViewRequest,
};
use novarocks_connector_types::LocalConnectorBindingKey;
use novarocks_connector_types::{
    ConnectorCurrentView, ConnectorStorageTableIdentifier, ConnectorViewCapabilities,
    ConnectorViewIdentity,
};
use uuid::Uuid;

type Outcome = ExternalMutationOutcome<ConnectorCatalogMutationReceipt>;
use ConnectorMaterializedViewMutation as Mutation;

enum Prepared {
    NoOp(Option<Box<Result<ConnectorCurrentView, ConnectorError>>>),
    Publish(Box<CatalogPublicationRequest>),
    PublishColumnComment(Box<CatalogPublicationRequest>, ColumnCommentTemplate),
}

struct ColumnCommentTemplate {
    view_uuid: Uuid,
    storage_table: ConnectorStorageTableIdentifier,
    version_id: i32,
}

pub(super) struct ReturningView {
    identity: ConnectorViewIdentity,
    column_comment: Option<ColumnCommentTemplate>,
}

fn require_capability(value: bool, description: &'static str) -> Result<(), ConnectorError> {
    if value {
        Ok(())
    } else {
        Err(unsupported(description))
    }
}

async fn check_capability(
    connector: &IcebergMetadata,
    operation: &Mutation,
    context: &ConnectorRequestContext,
) -> Result<(), ConnectorError> {
    let ConnectorViewCapabilities {
        load,
        create,
        commit,
        drop,
        rename,
        storage_table,
        ..
    } = connector.view_capabilities(context.clone()).await?;
    require_capability(load, "Iceberg catalog does not support loading views")?;
    match operation {
        Mutation::Create { .. } => {
            require_capability(create, "Iceberg catalog does not support creating views")?;
            require_capability(
                storage_table,
                "Iceberg catalog does not declare view storage-table writes",
            )
        }
        Mutation::Replace { .. } => {
            require_capability(commit, "Iceberg catalog does not support committing views")?;
            require_capability(
                storage_table,
                "Iceberg catalog does not declare view storage-table writes",
            )
        }
        Mutation::SetOwner { .. }
        | Mutation::PatchProperties { .. }
        | Mutation::SetColumnComment { .. } => {
            require_capability(commit, "Iceberg catalog does not support committing views")
        }
        Mutation::Drop { .. } | Mutation::CompensateCreate { .. } => {
            require_capability(drop, "Iceberg catalog does not support dropping views")
        }
        Mutation::Rename { .. } => {
            require_capability(rename, "Iceberg catalog does not support renaming views")
        }
    }
}

fn catalog_name(view: &ConnectorViewIdentity) -> CatalogTableName {
    CatalogTableName::discovery(view.namespace.clone(), view.view.clone())
}

async fn preflight_observation(
    connector: &IcebergMetadata,
    operation: &Mutation,
    context: &ConnectorRequestContext,
) -> PreparationResult<(ConnectorViewRequest, Option<LoadedViewDocument>)> {
    let view = operation.view();
    ensure_owner(connector, &view.catalog_name)?;
    if let Mutation::Rename { target, .. } = operation {
        ensure_owner(connector, &target.catalog_name)?;
        crate::catalog::delegate::table_ident(&catalog_name(target))?;
    }
    crate::catalog::delegate::table_ident(&catalog_name(view))?;
    check_capability(connector, operation, context).await?;
    let request = ConnectorViewRequest {
        view: view.clone(),
        context: context.clone(),
    };
    let observed = current::observe(connector, &request).await?;
    Ok((request, observed))
}

fn existing_materialized_view(
    observed: &LoadedViewDocument,
    expected_uuid: [u8; 16],
    context: &ConnectorRequestContext,
) -> PreparationResult<()> {
    let identity = observed.identify()?;
    context.check_active()?;
    if !matches!(identity.kind, ViewObjectKind::MaterializedView { .. }) {
        return Err(not_found("Iceberg materialized view does not exist").into());
    }
    if identity.version.uuid != expected_uuid {
        return Err(PreparationFailure(ConnectorMutationFailure::new(
            ConnectorMutationFailureKind::Conflict,
            "Iceberg materialized view UUID changed",
        )));
    }
    Ok(())
}

fn replacement(
    operation: &Mutation,
    request: &ConnectorViewRequest,
    loaded: &ViewMetadata,
) -> PreparationResult<(
    ValidatedViewReplace,
    Arc<[novarocks_connector_types::ConnectorViewColumn]>,
)> {
    let Mutation::Replace {
        definition,
        properties,
        storage_table,
        owner,
        ..
    } = operation
    else {
        return Err(invalid("materialized view replacement requires a replace intent").into());
    };
    let (definition, mut properties) = super::super::views::prepare_definition(
        definition,
        None,
        &view_properties(properties)?,
        &request.context,
    )?;
    properties.insert(RUN_AS_OWNER.to_owned(), owner.to_string());
    let storage = view_request::owned_storage_table(storage_table).map_err(PreparationFailure)?;
    let columns = current::declaration_columns(&definition.schema, &request.context)?;
    let validated = ValidatedViewReplace::validate_materialized(
        crate::catalog::delegate::table_ident(&catalog_name(&request.view))?,
        loaded,
        definition,
        properties,
        storage,
    )
    .map_err(PreparationFailure)?;
    Ok((validated, columns))
}

pub(in crate::catalog_control) async fn preflight_replace(
    connector: &IcebergMetadata,
    operation: Mutation,
    context: ConnectorRequestContext,
) -> Result<Arc<[novarocks_connector_types::ConnectorViewColumn]>, ConnectorError> {
    let result = async {
        let Mutation::Replace { expected_uuid, .. } = &operation else {
            return Err(invalid("materialized view replacement requires a replace intent").into());
        };
        let (request, observed) = preflight_observation(connector, &operation, &context).await?;
        let observed =
            observed.ok_or_else(|| not_found("Iceberg materialized view does not exist"))?;
        existing_materialized_view(&observed, *expected_uuid, &context)?;
        let loaded = observed.decode(&context)?;
        let (_, columns) = replacement(&operation, &request, &loaded)?;
        Ok::<_, PreparationFailure>(columns)
    }
    .await;
    result.map_err(|PreparationFailure(failure)| {
        failure.connector_source().cloned().unwrap_or_else(|| {
            ConnectorError::new(ConnectorErrorKind::InvalidRequest, failure.message())
        })
    })
}

async fn check_table_name(
    connector: &IcebergMetadata,
    view: &ConnectorViewIdentity,
    context: &ConnectorRequestContext,
) -> PreparationResult<()> {
    let runtime = connector.runtime();
    let binding = runtime
        .resources()
        .planning_binding()
        .for_request(context.clone());
    if runtime
        .novarocks_catalog()
        .table_exists_for_read(catalog_name(view), binding)
        .await?
    {
        return Err(PreparationFailure(
            ConnectorMutationFailure::new(
                ConnectorMutationFailureKind::AlreadyExists,
                "a table with the Iceberg view name already exists",
            )
            .with_existing_object(ConnectorObjectKind::Table),
        ));
    }
    Ok(())
}

fn write_column_doc(
    request: &ConnectorViewRequest,
    current: &ViewMetadata,
    column: &str,
    comment: Option<&str>,
    operation: ConnectorMutationOperationId,
) -> PreparationResult<Option<CommitViewRequest>> {
    let timestamp = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_err(|error| invalid(format!("system clock before epoch: {error}")))?;
    let timestamp_ms = i64::try_from(timestamp.as_millis())
        .map_err(|_| invalid("system clock milliseconds exceed the Iceberg timestamp domain"))?;
    view_request::column_comment(
        crate::catalog::delegate::table_ident(&catalog_name(&request.view))?,
        current,
        column,
        comment,
        timestamp_ms,
        operation,
    )
    .map_err(PreparationFailure)
}

async fn prepare(
    connector: &IcebergMetadata,
    operation: &Mutation,
    context: &ConnectorRequestContext,
    operation_id: ConnectorMutationOperationId,
) -> PreparationResult<Prepared> {
    let (request, observed) = preflight_observation(connector, operation, context).await?;
    let view = &request.view;
    if let Mutation::Create {
        definition,
        storage_table,
        properties,
        owner,
        policy,
        ..
    } = operation
    {
        check_table_name(connector, view, context).await?;
        if let Some(observed) = observed {
            match observed.classify(context)? {
                ViewObjectKind::MaterializedView { .. }
                    if *policy == CreatePolicy::NoOpIfExists =>
                {
                    let loaded = current::project_document(request, &observed);
                    return Ok(Prepared::NoOp(Some(Box::new(loaded))));
                }
                ViewObjectKind::MaterializedView { storage_table } => {
                    return Err(PreparationFailure(
                        view_request::materialized_view_already_exists(&storage_table),
                    ));
                }
                ViewObjectKind::View => {
                    return Err(PreparationFailure(
                        ConnectorMutationFailure::new(
                            ConnectorMutationFailureKind::AlreadyExists,
                            "Iceberg view already exists",
                        )
                        .with_existing_object(ConnectorObjectKind::View),
                    ));
                }
            }
        }
        let (definition, mut properties) = super::super::views::prepare_definition(
            definition,
            None,
            &view_properties(properties)?,
            context,
        )?;
        properties.insert(RUN_AS_OWNER.to_owned(), owner.to_string());
        properties.insert(
            current::MV_CREATE_OPERATION.to_owned(),
            Uuid::from_bytes(operation_id.to_bytes()).to_string(),
        );
        let storage =
            view_request::owned_storage_table(storage_table).map_err(PreparationFailure)?;
        let creation = view_request::ViewCreate::validate(
            view.view.to_string(),
            definition,
            properties,
            Some(storage),
        )
        .map_err(invalid)?;
        return Ok(Prepared::Publish(Box::new(
            CatalogPublicationRequest::CreateView {
                namespace: CatalogNamespaceName::discovery(view.namespace.clone()),
                creation,
            },
        )));
    }
    let Some(observed) = observed else {
        return if matches!(
            operation,
            Mutation::Drop {
                policy: DropPolicy::NoOpIfMissing,
                ..
            } | Mutation::CompensateCreate { .. }
        ) {
            Ok(Prepared::NoOp(None))
        } else {
            Err(not_found("Iceberg materialized view does not exist").into())
        };
    };
    if let Mutation::CompensateCreate { expected_uuid, .. } = operation {
        let current = observed.identify()?;
        context.check_active()?;
        if current.version.uuid != *expected_uuid {
            return Err(PreparationFailure(ConnectorMutationFailure::new(
                ConnectorMutationFailureKind::Conflict,
                "Iceberg view UUID changed before CREATE compensation",
            )));
        }
        return Ok(Prepared::Publish(Box::new(
            CatalogPublicationRequest::DropView(catalog_name(view)),
        )));
    }
    existing_materialized_view(
        &observed,
        operation
            .expected_uuid()
            .expect("existing view mutation has exact object identity"),
        context,
    )?;
    match operation {
        Mutation::Drop { .. } => {
            return Ok(Prepared::Publish(Box::new(
                CatalogPublicationRequest::DropView(catalog_name(view)),
            )));
        }
        Mutation::Rename { target, .. } => {
            check_table_name(connector, target, context).await?;
            return Ok(Prepared::Publish(Box::new(
                CatalogPublicationRequest::RenameView {
                    source: catalog_name(view),
                    destination: catalog_name(target),
                },
            )));
        }
        _ => {}
    }
    let loaded = observed.decode(context)?;
    let commit = match operation {
        Mutation::Replace { .. } => {
            let (validated, _) = replacement(operation, &request, &loaded)?;
            Some(CommitViewRequest::encode(
                &validated.with_write_marker(operation_id),
            ))
        }
        Mutation::SetOwner { owner, .. } => super::view_authorization::owner_update(
            crate::catalog::delegate::table_ident(&catalog_name(view))?,
            &loaded,
            owner,
        ),
        Mutation::PatchProperties { changes, .. } => {
            let keys = changes
                .iter()
                .map(|change| {
                    let key = match change {
                        ConnectorPropertyChange::Set { key, .. }
                        | ConnectorPropertyChange::Unset { key, .. } => key,
                    };
                    (key.clone(), Arc::<str>::from(""))
                })
                .collect::<Vec<_>>();
            view_properties(&keys)?;
            let updates =
                view_request::property_patch(&loaded, changes).map_err(PreparationFailure)?;
            Some(CommitViewRequest::patch(
                crate::catalog::delegate::table_ident(&catalog_name(view))?,
                loaded.uuid(),
                updates,
            ))
        }
        Mutation::SetColumnComment {
            column, comment, ..
        } => write_column_doc(&request, &loaded, column, comment.as_deref(), operation_id)?,
        Mutation::Create { .. }
        | Mutation::Drop { .. }
        | Mutation::CompensateCreate { .. }
        | Mutation::Rename { .. } => unreachable!(),
    };
    let Some(commit) = commit.filter(|commit| !commit.is_empty()) else {
        return Ok(Prepared::NoOp(Some(Box::new(current::project(
            request, &loaded,
        )))));
    };
    let publication = Box::new(CatalogPublicationRequest::CommitMaterializedView(commit));
    if let Mutation::SetColumnComment { .. } = operation
        && let Some(storage) = loaded.current_version().storage_table()
        && let ConnectorObjectKind::MaterializedView { storage_table } =
            storage.materialized_view_kind()
    {
        return Ok(Prepared::PublishColumnComment(
            publication,
            ColumnCommentTemplate {
                view_uuid: loaded.uuid(),
                storage_table,
                version_id: loaded.current_version_id(),
            },
        ));
    }
    Ok(Prepared::Publish(publication))
}

pub(super) async fn execute(
    original: &Original,
    receiving: &ConnectorCatalogMutationReceiving,
    operation: &Mutation,
) -> Result<Outcome, ConnectorError> {
    let request = &original.request;
    let connector = &original.connector;
    let prepared = connector
        .runtime()
        .resources()
        .catalog_runtime()
        .observe_preparation_async(
            prepare(connector, operation, &request.context, request.operation_id),
            |error| error.0.clone(),
        )
        .await;
    let seed = match receipt(connector, request.operation_id, request.operation.kind()) {
        Ok(seed) => seed,
        Err(error) => return Ok(known_uncommitted(error)),
    };
    let (publication, column_comment) = match prepared {
        Ok(Prepared::Publish(publication)) => (*publication, None),
        Ok(Prepared::PublishColumnComment(publication, template)) => (*publication, Some(template)),
        Ok(Prepared::NoOp(view)) => {
            let receipt = match view {
                Some(view) => seed.with_committed_view(*view),
                None => seed,
            };
            let finalization = ExternalMutationFinalization::Complete;
            receiving.record_needed_committed(
                ExternalMutationEffect::NoOp,
                &receipt,
                &finalization,
            )?;
            return Ok(Outcome::KnownCommitted {
                effect: ExternalMutationEffect::NoOp,
                receipt,
                finalization,
                cleanup: ExternalMutationFinalization::Complete,
            });
        }
        Err(PreparationFailure(failure)) => {
            return Ok(Outcome::KnownUncommitted {
                failure,
                cleanup: ExternalMutationFinalization::Complete,
            });
        }
    };
    let frozen: FrozenCatalogPublication = match publication.freeze(request.operation_id.to_bytes())
    {
        Ok(frozen) => frozen,
        Err(error) => return Ok(known_uncommitted(invalid(error.to_string()))),
    };
    let view = operation.view();
    let external = evidence(
        connector,
        request.operation_id,
        request.operation.kind(),
        IcebergMutationEvidenceTarget::Unattributable {
            namespace: view.namespace.to_string(),
            name: view.view.to_string(),
            expected_uuid: operation.expected_uuid().map(Uuid::from_bytes),
        },
    )?;
    let returning_view = (!matches!(
        operation,
        Mutation::Drop { .. } | Mutation::CompensateCreate { .. } | Mutation::Rename { .. }
    ))
    .then(|| ReturningView {
        identity: view.clone(),
        column_comment,
    });
    publish_catalog_request(
        original,
        receiving,
        frozen,
        external,
        PublicationReceipts::same(seed),
        returning_view,
    )
    .await
}

impl ReturningView {
    pub(super) fn project_receipt(
        self,
        mut receipt: ConnectorCatalogMutationReceipt,
        bytes: Option<Vec<u8>>,
        context: ConnectorRequestContext,
    ) -> ConnectorCatalogMutationReceipt {
        let operation_id = receipt.operation_id();
        let result = (|| {
            let bytes = bytes.ok_or_else(|| {
                ConnectorError::new(
                    ConnectorErrorKind::CorruptData,
                    "Iceberg view mutation omitted applied response metadata",
                )
            })?;
            let ident = crate::catalog::delegate::table_ident(&catalog_name(&self.identity))?;
            let document = LoadedViewDocument::from_response(ident, bytes);
            let request = ConnectorViewRequest {
                view: self.identity,
                context,
            };
            let Some(template) = self.column_comment else {
                return current::project_document(request, &document);
            };
            let metadata = document.decode_response()?;
            let version = metadata.current_version();
            let marker = Uuid::from_bytes(operation_id.to_bytes()).to_string();
            if metadata.uuid() == template.view_uuid
                && version.version_id() != template.version_id
                && version
                    .summary()
                    .get(view_request::OPERATION_ID_SUMMARY_KEY)
                    == Some(&marker)
                && version.storage_table().is_some_and(|storage| {
                    storage.materialized_view_kind()
                        == (ConnectorObjectKind::MaterializedView {
                            storage_table: template.storage_table.clone(),
                        })
                })
            {
                let owner = LocalConnectorBindingKey {
                    catalog_name: receipt.descriptor().catalog_name.clone(),
                    incarnation: receipt.incarnation(),
                };
                let change = crate::commit::mv_view_version_carry::ViewVersionConfirmation::capture(
                    owner,
                    *template.view_uuid.as_bytes(),
                    template.storage_table,
                    template.version_id,
                    version.version_id(),
                    operation_id,
                );
                receipt = receipt.clone().with_mv_view_version_change(change);
            }
            current::project(request, &metadata)
        })();
        receipt.with_committed_view(result)
    }
}
