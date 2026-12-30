// SPDX-License-Identifier: Apache-2.0

use super::{
    GlueClient, candidate, create, projection,
    publication::{not_sent, rejected},
    read,
};
use crate::access_binding::IcebergReadBinding;
use crate::catalog::{
    CatalogTableName,
    publication::EvidenceContext,
    publication_send::{
        CatalogHandoff, CatalogSendCompletion, FinalizationWork, PreparationResult,
        PreparedCatalogSend, PreparedPublication,
    },
    transaction::CommitProof,
};
use crate::commit::{
    attempt::observation::CatalogSendEvidence as Evidence, model::FrozenRequest,
    publication_descriptor::GluePublication,
};
use async_trait::async_trait;
use aws_sdk_glue::types::TableInput;
use novarocks_connector_api::connector::{
    ConnectorOperationControl, ConnectorRequestContext, ExternalMutationFinalization,
};
use novarocks_connector_types::OperationIdentity;
use std::{collections::HashMap, sync::Arc};

struct Update {
    client: Arc<GlueClient>,
    context: ConnectorRequestContext,
    target: CatalogTableName,
    facts: Box<GluePublication>,
    input: TableInput,
    document: bytes::Bytes,
}

pub(super) async fn prepare(
    client: Arc<GlueClient>,
    context: ConnectorRequestContext,
    request: FrozenRequest,
    facts: Box<GluePublication>,
) -> PreparationResult<PreparedPublication> {
    let target = CatalogTableName::from_identifier(request.identifier());
    let mut parameters = HashMap::new();
    let (metadata, owner) = if let Some(commit) = &request.glue {
        let Some(previous) = facts.previous.as_ref() else {
            return Err(read::invalid("Missing previous Glue metadata location").into());
        };
        parameters.insert("previous_metadata_location".into(), previous.clone());
        (&commit.metadata, commit.baseline.owner.as_deref())
    } else {
        let Some((metadata, _)) = &request.create_metadata else {
            return Err(read::invalid("Missing initial Glue metadata").into());
        };
        let owner = match context.identity() {
            OperationIdentity::Statement(identity) => Some(identity.user().as_ref()),
            OperationIdentity::Background => None,
        };
        (metadata, owner)
    };
    let mut input = projection::table_input(
        &target.name,
        owner,
        metadata,
        &facts.location,
        parameters,
        client.settings.cache_metadata,
    )?;
    if let Some(commit) = &request.glue {
        input
            .storage_descriptor
            .as_mut()
            .expect("projected descriptor")
            .location = commit.baseline.location.clone();
    }
    let document = candidate::encode(metadata, &facts.location).await?;
    context.check_active()?;
    Ok(PreparedPublication::Mutation {
        binding: None,
        send: Box::new(Update {
            client,
            context,
            target,
            facts,
            input,
            document,
        }),
    })
}

#[derive(Debug, PartialEq, Eq)]
enum Observation {
    Applied,
    Concurrent,
    Occupied,
    Unknown,
}

impl GluePublication {
    fn classify(
        &self,
        pointer: &str,
        metadata: &crate::iceberg::spec::TableMetadata,
    ) -> Observation {
        if self.confirms(metadata, Some(pointer)) {
            return Observation::Applied;
        }
        let Some(base) = &self.previous else {
            return Observation::Occupied;
        };
        if self.table_uuid == metadata.uuid()
            && (pointer == base
                || metadata
                    .metadata_log()
                    .iter()
                    .any(|entry| &entry.metadata_file == base))
        {
            return Observation::Concurrent;
        }
        Observation::Unknown
    }
}

impl Update {
    async fn observe(&self, binding: &IcebergReadBinding) -> Observation {
        let Ok(record) = self
            .client
            .get_table(&self.target.namespace, &self.target.name)
            .await
        else {
            return Observation::Unknown;
        };
        if !read::is_iceberg(&record) {
            return if self.facts.previous.is_none() {
                Observation::Occupied
            } else {
                Observation::Unknown
            };
        }
        let Some(pointer) = read::metadata_location(&record) else {
            return Observation::Unknown;
        };
        if pointer == self.facts.location {
            // put_new made this immutable path unique to this publication.
            return Observation::Applied;
        }
        let Ok(metadata) = read::read_metadata(pointer, binding.clone()).await else {
            return Observation::Unknown;
        };
        self.facts.classify(pointer, &metadata)
    }
    async fn publish(&self) -> Result<(), super::client::Failure> {
        let c = &self.client;
        if let Some(version) = &self.facts.version {
            c.conditional(|| {
                c.sdk
                    .update_table()
                    .set_catalog_id(c.catalog_id())
                    .database_name(self.target.namespace.as_ref())
                    .table_input(self.input.clone())
                    .version_id(version)
                    .skip_archive(c.settings.skip_archive)
                    .send()
            })
            .await?;
        } else {
            c.call(false, || {
                c.sdk
                    .create_table()
                    .set_catalog_id(c.catalog_id())
                    .database_name(self.target.namespace.as_ref())
                    .table_input(self.input.clone())
                    .send()
            })
            .await?;
        }
        Ok(())
    }
}

#[async_trait]
impl PreparedCatalogSend for Update {
    async fn send_once(
        self: Box<Self>,
        evidence: EvidenceContext,
        handoff: CatalogHandoff,
    ) -> CatalogSendCompletion {
        let io = match evidence.for_io(&self.context) {
            Ok(io) => io,
            Err(e) => return not_sent(e),
        };
        let binding = self.client.binding.for_request(io);
        if let Err(e) = create::put_new(&self.facts.location, self.document.clone(), &binding).await
        {
            return not_sent(e);
        }
        if let Err(e) = self
            .context
            .check_active()
            .and_then(|_| handoff.authorize())
        {
            remove(&self.facts.location, &binding).await;
            return not_sent(e);
        }
        if let Err(mut failure) = self.publish().await {
            let conflict = failure.code == "ConcurrentModificationException";
            let exists = failure.code == "AlreadyExistsException" && self.facts.previous.is_none();
            if failure.uncertain || conflict || exists {
                match self.observe(&binding).await {
                    Observation::Applied => {}
                    Observation::Concurrent if conflict => {
                        // Keep rejected conditional candidates for orphan removal.
                        failure.uncertain = false;
                        return CatalogSendCompletion::evidence(rejected(failure));
                    }
                    Observation::Occupied if exists && !failure.uncertain => {
                        remove(&self.facts.location, &binding).await;
                        return CatalogSendCompletion::evidence(rejected(failure));
                    }
                    _ => {
                        failure.uncertain = true;
                        return CatalogSendCompletion::evidence(rejected(failure));
                    }
                }
            } else {
                remove(&self.facts.location, &binding).await;
                return CatalogSendCompletion::evidence(rejected(failure));
            }
        }
        let mut proof = CommitProof::applied(self.facts.snapshot)
            .with_table_uuid(self.facts.table_uuid.to_string());
        proof.metadata_location = Some(self.facts.location.into());
        let mut completion = CatalogSendCompletion::evidence(Evidence::Applied { proof });
        if !self.facts.expired.is_empty() {
            completion.finalization = Some(Box::new(HistoryCleanup {
                context: self.context,
                binding,
                expired: self.facts.expired,
            }));
        }
        completion
    }
}

async fn remove(location: &str, binding: &IcebergReadBinding) {
    let io = crate::fs_io::build_file_io_for_location(location, binding.clone());
    if io.delete(location).await.is_err() {
        tracing::warn!("Could not delete an unreferenced Glue metadata file");
    }
}

pub(crate) async fn retire(expired: &[String], binding: &IcebergReadBinding) {
    for location in expired {
        remove(location, binding).await;
    }
}

struct HistoryCleanup {
    context: ConnectorRequestContext,
    binding: IcebergReadBinding,
    expired: Vec<String>,
}

#[async_trait]
impl FinalizationWork for HistoryCleanup {
    async fn run(self: Box<Self>, context: EvidenceContext) -> ExternalMutationFinalization {
        match context.for_io(&self.context) {
            Ok(io) => retire(&self.expired, &self.binding.for_request(io)).await,
            Err(_) => tracing::warn!("Glue metadata history cleanup could not start"),
        }
        ExternalMutationFinalization::Complete
    }
}
