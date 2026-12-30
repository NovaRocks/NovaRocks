// SPDX-License-Identifier: Apache-2.0

use super::{GlueCatalog, GlueClient, client::Failure, create, projection, read};
use crate::access_binding::IcebergReadBinding;
use crate::catalog::{
    CatalogNamespaceName, NovaRocksCatalog,
    admission::{CatalogAdmissionTarget, CatalogOperation},
    catalog_request::{CatalogPublicationRequest as Request, FrozenCatalogPublication},
    publication::EvidenceContext,
    publication_send::{
        CatalogHandoff, CatalogSendCompletion, PreparationFailure, PreparationResult,
        PreparedCatalogSend, PreparedPublication,
    },
    transaction::CommitProof,
};
use crate::commit::attempt::observation::{CatalogSendEvidence as Evidence, ProtocolObservation};
use async_trait::async_trait;
use aws_sdk_glue::types::DatabaseInput;
use novarocks_connector_api::connector::{
    ConnectorListingPageSize, ConnectorMutationFailure as MutationFailure,
    ConnectorMutationFailureKind as Kind, ConnectorOperationControl, ConnectorRequestContext,
};
use novarocks_connector_types::{ConnectorError, OperationIdentity};
use std::sync::Arc;

struct Publication {
    client: Arc<GlueClient>,
    context: ConnectorRequestContext,
    binding: IcebergReadBinding,
    request: Request,
    source: Option<Box<super::drop::DropSource>>,
}

impl GlueCatalog {
    pub(super) async fn prepare_native(
        &self,
        request: FrozenCatalogPublication,
        context: ConnectorRequestContext,
        binding: IcebergReadBinding,
    ) -> PreparationResult<PreparedPublication> {
        if let CatalogAdmissionTarget::Namespace(namespace) = &request.target {
            let exists = self
                .listing
                .run(
                    &context,
                    self.selected(&context, self.namespace_exists(namespace.clone())),
                )
                .await?;
            if request.namespace_no_op(exists)? {
                return Ok(PreparedPublication::NoOp);
            }
            // A presentation listing may omit inaccessible pages. A drop
            // needs a complete, unfiltered observation of all object kinds.
            if request.operation == CatalogOperation::DropNamespace {
                let occupancy = self
                    .native_namespace_occupancy(
                        &namespace.namespace,
                        ConnectorListingPageSize::DEFAULT,
                        &context,
                    )
                    .await?;
                if occupancy != novarocks_connector_types::ConnectorNamespaceOccupancy::Empty {
                    return Err(PreparationFailure(MutationFailure::new(
                        Kind::NamespaceNotEmpty,
                        "Glue database is not empty",
                    )));
                }
            }
        }
        context.check_active()?;
        let (request, source) = request.into_glue()?;
        Ok(PreparedPublication::Mutation {
            binding: None,
            send: Box::new(Publication {
                client: Arc::clone(&self.client),
                context,
                binding,
                request,
                source,
            }),
        })
    }
}

pub(super) fn rejected(failure: Failure) -> Evidence {
    let kind = match failure.code.as_str() {
        "AlreadyExistsException" => Kind::AlreadyExists,
        "EntityNotFoundException" => Kind::NotFound,
        "ConcurrentModificationException" => Kind::Conflict,
        "AccessDeniedException" | "AccessDenied" => Kind::PermissionDenied,
        "InvalidInputException" => Kind::InvalidRequest,
        _ => Kind::Unavailable,
    };
    let observation = ProtocolObservation {
        adapter: "glue",
        stage: "sdk",
        ..Default::default()
    };
    let error = MutationFailure::new(kind, failure.message());
    if failure.uncertain {
        Evidence::Unknown {
            failure: error,
            observation,
        }
    } else {
        Evidence::Rejected {
            failure: error,
            observation,
        }
    }
}

pub(super) fn not_sent(error: ConnectorError) -> CatalogSendCompletion {
    CatalogSendCompletion::evidence(Evidence::NotSent {
        failure: MutationFailure::from_connector(error),
    })
}
fn applied(proof: CommitProof) -> CatalogSendCompletion {
    CatalogSendCompletion::evidence(Evidence::Applied { proof })
}

#[async_trait]
impl PreparedCatalogSend for Publication {
    async fn send_once(
        self: Box<Self>,
        evidence: EvidenceContext,
        handoff: CatalogHandoff,
    ) -> CatalogSendCompletion {
        let Publication {
            client,
            context,
            binding,
            request,
            source,
        } = *self;
        let io = match evidence.for_io(&context) {
            Ok(io) => io,
            Err(error) => return not_sent(error),
        };
        let binding = binding.for_request(io);
        match request {
            Request::Handoff(action) => action.send(&client, handoff).await,
            Request::CreateNamespace {
                namespace,
                properties,
                no_op_if_exists,
            } => {
                let input = DatabaseInput::builder()
                    .name(namespace.namespace.as_ref())
                    .set_location_uri(properties.get("location").cloned())
                    .build()
                    .expect("database name is present");
                if let Err(error) = handoff.authorize() {
                    return not_sent(error);
                }
                let result = client
                    .call(false, || {
                        client
                            .sdk
                            .create_database()
                            .set_catalog_id(client.catalog_id())
                            .database_input(input.clone())
                            .send()
                    })
                    .await;
                match result {
                    Ok(_) => applied(CommitProof::applied(None)),
                    Err(e) if no_op_if_exists && e.code == "AlreadyExistsException" => {
                        applied(CommitProof::no_op())
                    }
                    Err(e) => CatalogSendCompletion::evidence(rejected(e)),
                }
            }
            Request::DropNamespace {
                namespace,
                no_op_if_missing,
            } => {
                if let Err(error) = handoff.authorize() {
                    return not_sent(error);
                }
                let result = client
                    .call(false, || {
                        client
                            .sdk
                            .delete_database()
                            .set_catalog_id(client.catalog_id())
                            .name(namespace.namespace.as_ref())
                            .send()
                    })
                    .await;
                match result {
                    Ok(_) => applied(CommitProof::applied(None)),
                    Err(e) if no_op_if_missing && e.code == "EntityNotFoundException" => {
                        applied(CommitProof::no_op())
                    }
                    Err(e) => CatalogSendCompletion::evidence(rejected(e)),
                }
            }
            Request::DropTable { table, purge, .. } => {
                let Some(source) = source else {
                    return not_sent(read::invalid("Missing original Glue DROP observation"));
                };
                if let Err(error) = handoff.authorize() {
                    return not_sent(error);
                }
                let result = client
                    .call(false, || {
                        client
                            .sdk
                            .delete_table()
                            .set_catalog_id(client.catalog_id())
                            .database_name(table.namespace.as_ref())
                            .name(table.name.as_ref())
                            .send()
                    })
                    .await;
                if let Err(error) = result {
                    if error.uncertain {
                        let observed = match client.get_table(&table.namespace, &table.name).await {
                            Ok(record)
                                if read::metadata_location(&record)
                                    == source.receipt().metadata_location.as_deref() =>
                            {
                                "same pointer"
                            }
                            Ok(_) => "changed pointer",
                            Err(e)
                                if e.kind()
                                    == novarocks_connector_types::ConnectorErrorKind::NotFound =>
                            {
                                "absent"
                            }
                            Err(_) => "unavailable",
                        };
                        tracing::warn!(observed, "Glue DeleteTable outcome remains unknown");
                    }
                    return CatalogSendCompletion::evidence(rejected(error));
                }
                let mut completion = applied(CommitProof::applied(None));
                if purge {
                    completion.finalization = Some(Box::new(super::drop::Cleanup {
                        source,
                        context,
                        binding,
                    }));
                }
                completion
            }
            Request::CreateTable {
                namespace,
                creation,
                no_op_if_exists,
            } => {
                let name = creation.name.clone();
                let candidate = match create::prepare_empty(creation, &binding).await {
                    Ok(value) => value,
                    Err(e) => return not_sent(e),
                };
                let owner = match context.identity() {
                    OperationIdentity::Statement(identity) => Some(identity.user().as_ref()),
                    OperationIdentity::Background => None,
                };
                let input = match projection::table_input(
                    &name,
                    owner,
                    &candidate.metadata,
                    &candidate.metadata_location,
                    Default::default(),
                    client.settings.cache_metadata,
                ) {
                    Ok(input) => input,
                    Err(e) => {
                        discard(&binding, &candidate).await;
                        return not_sent(e);
                    }
                };
                if let Err(error) = handoff.authorize() {
                    discard(&binding, &candidate).await;
                    return not_sent(error);
                }
                let result = client
                    .call(false, || {
                        client
                            .sdk
                            .create_table()
                            .set_catalog_id(client.catalog_id())
                            .database_name(namespace.namespace.as_ref())
                            .table_input(input.clone())
                            .send()
                    })
                    .await;
                if let Err(e) = result {
                    let observed = if e.uncertain || e.code == "AlreadyExistsException" {
                        client
                            .owns_candidate(&namespace, &name, &candidate, &binding)
                            .await
                    } else {
                        Some(false)
                    };
                    if observed.is_none() || (e.uncertain && observed != Some(true)) {
                        let mut unknown = e;
                        unknown.uncertain = true;
                        return CatalogSendCompletion::evidence(rejected(unknown));
                    }
                    if observed == Some(false) {
                        discard(&binding, &candidate).await;
                        if e.code == "AlreadyExistsException" && no_op_if_exists {
                            return applied(CommitProof::no_op());
                        }
                        return CatalogSendCompletion::evidence(rejected(e));
                    }
                }
                let mut proof = CommitProof::applied(candidate.metadata.current_snapshot_id())
                    .with_table_uuid(candidate.metadata.uuid().to_string());
                proof.metadata_location = Some(candidate.metadata_location.into());
                applied(proof)
            }
            _ => CatalogSendCompletion::evidence(Evidence::NotSent {
                failure: MutationFailure::new(Kind::Unsupported, "Unsupported Glue publication"),
            }),
        }
    }
}

impl GlueClient {
    async fn owns_candidate(
        &self,
        namespace: &CatalogNamespaceName,
        name: &str,
        candidate: &create::InitialTable,
        binding: &IcebergReadBinding,
    ) -> Option<bool> {
        let record = self.get_table(&namespace.namespace, name).await.ok()?;
        if !read::is_iceberg(&record) {
            return Some(false);
        }
        let location = read::metadata_location(&record)?;
        Some(
            location == candidate.metadata_location
                || read::read_metadata(location, binding.clone())
                    .await
                    .ok()?
                    .uuid()
                    == candidate.metadata.uuid(),
        )
    }
}

async fn discard(binding: &IcebergReadBinding, candidate: &create::InitialTable) {
    for location in [&candidate.metadata_location, &candidate.manifest_list] {
        let io = crate::fs_io::build_file_io_for_location(location, binding.clone());
        if io.delete(location).await.is_err() {
            tracing::warn!("Could not clean an unpublished Glue candidate file");
        }
    }
}
