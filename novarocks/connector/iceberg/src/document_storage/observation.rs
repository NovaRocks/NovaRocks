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

use bytes::Bytes;
use novarocks_connector_api::connector::{
    ConnectorDocumentDiscoveryPage, ConnectorDocumentDiscoveryRequest,
    ConnectorDocumentStorageObservation, KeyedDocumentDefinition, KeyedDocumentDefinitionRequest,
    KeyedDocumentObservationRequest, KeyedDocumentReadError,
};
use novarocks_connector_types::ConnectorCommittedVersion;
use novarocks_connector_types::{
    CatalogConnectorBinding, ConnectorError, ConnectorErrorKind,
    ConnectorTableObjectBindingFailure, ConnectorTableObjectId, LocalConnectorBindingEpoch,
};
#[derive(Debug, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct CommittedVersionV1 {
    version: u16,
    #[expect(
        dead_code,
        reason = "The versioned observation payload keeps the table UUID as an identity fact for downstream decoders."
    )]
    table_uuid: String,
    metadata_location: Option<String>,
    #[expect(
        dead_code,
        reason = "The versioned observation payload keeps the metadata update time as a committed-version fact."
    )]
    last_updated_ms: i64,
    current_snapshot_id: Option<i64>,
}

pub(crate) fn table_object_id(
    metadata: &crate::iceberg::spec::TableMetadata,
) -> Result<ConnectorTableObjectId, ConnectorError> {
    ConnectorTableObjectId::try_new(Bytes::from(metadata.uuid().to_string()))
}

pub(crate) fn committed_version(
    table: &crate::iceberg::table::Table,
) -> Result<ConnectorCommittedVersion, ConnectorError> {
    committed_version_from_metadata(table.metadata(), table.metadata_location())
}

/// The metadata and catalog pointer must come from one frozen connector read.
pub(crate) fn committed_version_from_metadata(
    metadata: &crate::iceberg::spec::TableMetadata,
    metadata_location: Option<&str>,
) -> Result<ConnectorCommittedVersion, ConnectorError> {
    let payload = serde_json::to_vec(&serde_json::json!({
        "version": 1,
        "table_uuid": metadata.uuid().to_string(),
        "metadata_location": metadata_location,
        "last_updated_ms": metadata.last_updated_ms(),
        "current_snapshot_id": metadata.current_snapshot_id(),
    }))
    .map(Bytes::from)
    .map_err(|error| {
        ConnectorError::new(
            ConnectorErrorKind::Internal,
            format!("encode Iceberg committed metadata version: {error}"),
        )
    })?;
    ConnectorCommittedVersion::try_new(payload, metadata.current_snapshot_id())
}

pub(crate) fn validate_expected_object(
    expected: &ConnectorTableObjectId,
    metadata: &crate::iceberg::spec::TableMetadata,
) -> Result<(), ConnectorError> {
    if &table_object_id(metadata)? != expected {
        return Err(ConnectorError::table_object_binding(
            ConnectorTableObjectBindingFailure::Replaced,
            "Iceberg table name now resolves to a different table UUID",
        ));
    }
    Ok(())
}

fn aggregate_state_load_error(error: ConnectorError) -> ConnectorError {
    // An exact catalog load of the name from the durable T binding established
    // absence. Leave permission, control and transient failures with their author.
    if error.kind() == ConnectorErrorKind::NotFound && !error.is_table_object_binding_failure() {
        ConnectorError::table_object_binding(
            ConnectorTableObjectBindingFailure::Missing,
            "Iceberg aggregate state table no longer resolves for its durable object binding",
        )
    } else {
        error
    }
}

impl ConnectorDocumentStorageObservation for super::create::IcebergDocumentStorage {
    fn mv_purge_ownership_property(
        &self,
        condition: novarocks_connector_api::connector::ConnectorMvTablePurgeCondition,
    ) -> Result<(std::sync::Arc<str>, Option<std::sync::Arc<str>>), ConnectorError> {
        use super::keyed::{envelope, keys};
        use novarocks_connector_api::connector::{
            AGGREGATE_STATE_DOCUMENT_OWNER, AGGREGATE_STATE_OWNER_SLOT,
            ConnectorMvTablePurgeCondition, ConnectorSlotName, MV_RESULT_DOCUMENT_OWNER,
            aggregate_state_storage_owner,
        };
        match condition {
            ConnectorMvTablePurgeCondition::ManagedResult(root) => Ok((
                keys::root_key(MV_RESULT_DOCUMENT_OWNER).into(),
                Some(root.to_hex().into()),
            )),
            ConnectorMvTablePurgeCondition::ForeignResult => {
                Ok((keys::root_key(MV_RESULT_DOCUMENT_OWNER).into(), None))
            }
            ConnectorMvTablePurgeCondition::ManagedAggregateOwner(owner) => {
                let slot = ConnectorSlotName::try_new(
                    AGGREGATE_STATE_DOCUMENT_OWNER,
                    AGGREGATE_STATE_OWNER_SLOT,
                )?;
                aggregate_state_storage_owner(&std::collections::BTreeMap::from([(
                    slot.clone(),
                    owner.clone(),
                )]))?;
                Ok((
                    keys::slot_key(&slot).into(),
                    Some(envelope::encode_slot(&slot, &owner.value, owner.writer)?.into()),
                ))
            }
        }
    }

    fn prepare_mv_storage_reset(
        &self,
        base: &novarocks_connector_api::connector::ConnectorMvStorageResetBase,
        table: &novarocks_connector_api::connector::ConnectorTableMetadata,
        definition: &novarocks_connector_api::connector::ConnectorMvStorageResetDefinition,
        context: &novarocks_connector_api::connector::ConnectorRequestContext,
    ) -> Result<novarocks_connector_api::connector::ConnectorPreparedMvStorageReset, ConnectorError>
    {
        let observed = original_layout_observation(self, &base.admission, table, context)?;
        crate::catalog_control::staged_create::prepare_mv_storage_reset(
            base,
            observed.access.metadata(),
            observed.access.metadata_location(),
            definition,
            context,
        )
    }

    fn prepare_aggregate_state_replacement_layout(
        &self,
        declaration: &novarocks_connector_api::connector::ConnectorDocumentPublicationDeclaration,
        table: &novarocks_connector_api::connector::ConnectorTableMetadata,
        definition: &novarocks_connector_api::connector::ConnectorAggregateStateLayoutDefinition,
        context: &novarocks_connector_api::connector::ConnectorRequestContext,
    ) -> Result<
        novarocks_connector_api::connector::ConnectorPreparedAggregateStateLayout,
        ConnectorError,
    > {
        let observed = original_layout_observation(self, declaration.admission(), table, context)?;
        crate::commit::write_stack::aggregate_state_layout::prepare_replacement(
            declaration,
            observed.access.metadata(),
            definition,
            context,
        )
    }

    fn prepare_aggregate_state_layout(
        &self,
        declaration: &novarocks_connector_api::connector::ConnectorDocumentPublicationDeclaration,
        table: &novarocks_connector_api::connector::ConnectorTableMetadata,
        fields: &[novarocks_connector_api::connector::ConnectorAggregateStateFieldReplacement],
        partitioning: Option<
            &novarocks_connector_api::connector::ConnectorManagedPartitionSpecReplacement,
        >,
        context: &novarocks_connector_api::connector::ConnectorRequestContext,
    ) -> Result<
        novarocks_connector_api::connector::ConnectorPreparedAggregateStateLayout,
        ConnectorError,
    > {
        let observed = original_layout_observation(self, declaration.admission(), table, context)?;
        crate::commit::write_stack::aggregate_state_layout::prepare(
            declaration,
            observed.access.metadata(),
            fields,
            partitioning,
            context,
        )
    }

    fn project_aggregate_state(
        &self,
        request: &KeyedDocumentObservationRequest,
        table: &novarocks_connector_api::connector::ConnectorTableMetadata,
        storage: &ConnectorTableObjectId,
        published: Option<i64>,
    ) -> Result<
        novarocks_connector_api::connector::ConnectorAggregateStateObservation,
        KeyedDocumentReadError,
    > {
        let observed = original_document_observation(
            self,
            &KeyedDocumentDefinitionRequest {
                owner: request.owner.clone(),
                catalog_handle: request.catalog_handle.clone(),
                target: request.target.clone(),
                context: request.context.clone(),
            },
            table,
        )?;
        project_aggregate_original(
            observed.access.metadata(),
            observed.access.metadata_location(),
            request,
            storage,
            published,
        )
    }

    fn observe_aggregate_state<'a>(
        &'a self,
        request: &'a KeyedDocumentObservationRequest,
        storage: &'a ConnectorTableObjectId,
        published: Option<i64>,
    ) -> futures::future::BoxFuture<
        'a,
        Result<
            novarocks_connector_api::connector::ConnectorAggregateStateObservation,
            KeyedDocumentReadError,
        >,
    > {
        Box::pin(async move {
            let table = load_keyed_table_async(self, request, crate::catalog::SnapshotLoading::All)
                .await
                .map_err(aggregate_state_load_error)?;
            let current =
                super::keyed::project_view(table.metadata(), request, committed_version(&table)?)?;
            super::keyed::aggregate_state::observe(
                table.metadata(),
                current,
                storage,
                published,
                &request.context,
            )
        })
    }

    fn observe_keyed_documents(
        &self,
        request: novarocks_connector_api::connector::KeyedDocumentObservationRequest,
    ) -> Result<
        novarocks_connector_api::connector::KeyedDocumentView,
        novarocks_connector_api::connector::KeyedDocumentReadError,
    > {
        let table = load_keyed_table(self, &request, crate::catalog::SnapshotLoading::Refs)?;
        super::keyed::project_view(table.metadata(), &request, committed_version(&table)?)
    }

    fn observe_keyed_documents_async(
        &self,
        request: novarocks_connector_api::connector::KeyedDocumentObservationRequest,
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<
                    Output = Result<
                        novarocks_connector_api::connector::KeyedDocumentView,
                        novarocks_connector_api::connector::KeyedDocumentReadError,
                    >,
                > + Send
                + '_,
        >,
    > {
        Box::pin(async move {
            let table =
                load_keyed_table_async(self, &request, crate::catalog::SnapshotLoading::Refs)
                    .await?;
            super::keyed::project_view(table.metadata(), &request, committed_version(&table)?)
        })
    }

    fn observe_mv_publication_async(
        &self,
        request: novarocks_connector_api::connector::KeyedDocumentObservationRequest,
    ) -> futures::future::BoxFuture<
        '_,
        Result<
            novarocks_connector_api::connector::KeyedMvPublicationObservation,
            novarocks_connector_api::connector::KeyedDocumentReadError,
        >,
    > {
        use novarocks_connector_api::connector::KeyedMvPublicationObservation;
        Box::pin(async move {
            use crate::catalog::SnapshotLoading;

            let mut table = load_keyed_table_async(self, &request, SnapshotLoading::Refs).await?;
            let version = committed_version(&table)?;
            let mut view = super::keyed::project_view(table.metadata(), &request, version.clone())?;
            let mut snapshot_path = Vec::new();
            let mut seen = std::collections::BTreeSet::new();
            let mut next = view.current_snapshot;
            let mut complete = false;
            while let Some(id) = next {
                super::context::check_context(&request.context)?;
                if !seen.insert(id) {
                    return Err(ConnectorError::new(
                        ConnectorErrorKind::CorruptData,
                        "cyclic MV snapshot history",
                    )
                    .into());
                }
                // Refs retains main. A missing snapshot after a visited Replace
                // needs history from the same committed metadata revision.
                if !complete
                    && !snapshot_path.is_empty()
                    && table.metadata().snapshot_by_id(id).is_none()
                {
                    let unavailable = |reason| {
                        ConnectorError::new(
                            ConnectorErrorKind::Unavailable,
                            format!("Frozen Iceberg MV publication history cannot be completed: {reason}"),
                        )
                        .with_retryable_before_progress()
                    };
                    if table.metadata_location().is_none_or(str::is_empty) {
                        return Err(unavailable("the held metadata location is missing").into());
                    }
                    let history =
                        load_keyed_table_async(self, &request, SnapshotLoading::All).await?;
                    if committed_version(&history)? != version {
                        return Err(unavailable("the committed metadata revision changed").into());
                    }
                    table = history;
                    complete = true;
                    view = super::keyed::project_view(table.metadata(), &request, version.clone())?;
                }
                let metadata = table.metadata();
                let Some(snapshot) = metadata.snapshot_by_id(id) else {
                    break;
                };
                let projected = super::keyed::view::project_snapshot_scope(snapshot, true, true)?;
                let stop = !projected.continues_mv_history();
                if stop {
                    for record in &projected.records {
                        super::keyed::view::validate_record_binding(metadata, record)?;
                    }
                }
                next = if stop { None } else { projected.parent };
                snapshot_path.push(projected);
            }
            Ok(KeyedMvPublicationObservation {
                view,
                snapshot_path,
            })
        })
    }

    fn prepare_mv_partition_removal<'a>(
        &'a self,
        table: &'a novarocks_connector_api::connector::ConnectorTableMetadata,
        selection: &'a novarocks_connector_api::connector::read_stack::ConnectorMvTargetPartitionSelection,
        context: novarocks_connector_api::connector::ConnectorRequestContext,
    ) -> futures::future::BoxFuture<
        'a,
        Result<novarocks_connector_api::connector::ConnectorMvPartitionRemoval, ConnectorError>,
    > {
        use crate::catalog_control::statistics::scoped_cpu::scoped_prepared_source::IcebergObservedSourceReadFacts;
        use novarocks_connector_api::connector::{
            ConnectorMvPartitionRemoval, ConnectorProcessLocalPayload,
        };
        use novarocks_connector_types::LocalConnectorBindingKey;

        Box::pin(async move {
            super::context::check_context(&context)?;
            let owner = LocalConnectorBindingKey {
                catalog_name: self.descriptor().catalog_name.clone(),
                incarnation: self.incarnation(),
            };
            let source = table.source_read_facts().ok_or_else(|| {
                ConnectorError::new(
                    ConnectorErrorKind::InvalidRequest,
                    "Iceberg partition removal requires the original table observation",
                )
            })?;
            let observed = IcebergObservedSourceReadFacts::current(
                source,
                &owner,
                &table.identity.namespace,
                &table.identity.table,
            )?;
            validate_expected_object(selection.object_id(), observed.access.metadata())?;
            let resources = self.runtime().resources();
            let physical = observed.access.reacquired_request_scoped(
                resources.planning_binding().for_request(context.clone()),
                resources.catalog_runtime().iceberg_runtime().clone(),
            )?;
            let proof = crate::commit::filter_delete::observe_partition_removal(
                physical.table.metadata_ref(),
                selection,
                physical.table.file_io(),
                &context,
            )
            .await
            .map_err(|error| {
                use std::error::Error as _;
                error
                    .source()
                    .and_then(|source| source.downcast_ref::<ConnectorError>())
                    .cloned()
                    .unwrap_or_else(|| crate::catalog::error::map_read_error(&error))
            })?;
            Ok(ConnectorMvPartitionRemoval::new(
                selection.clone(),
                proof.visible_rows(),
                ConnectorProcessLocalPayload::new(owner, std::sync::Arc::new(proof)),
            ))
        })
    }

    fn project_keyed_snapshot(
        &self,
        table: &novarocks_connector_api::connector::ConnectorTableMetadata,
        snapshot_id: i64,
        include_private_records: bool,
        context: &novarocks_connector_api::connector::ConnectorRequestContext,
    ) -> Result<
        Option<novarocks_connector_api::connector::KeyedSnapshotObservation>,
        KeyedDocumentReadError,
    > {
        use crate::catalog_control::statistics::scoped_cpu::scoped_prepared_source::IcebergObservedSourceReadFacts;
        use novarocks_connector_types::LocalConnectorBindingKey;

        super::context::check_context(context)?;
        let owner = LocalConnectorBindingKey {
            catalog_name: self.descriptor().catalog_name.clone(),
            incarnation: self.incarnation(),
        };
        if table.identity.catalog_name != owner.catalog_name
            || table.table.owner() != &owner.catalog_name
        {
            return Err(ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "Iceberg snapshot projection belongs to another catalog",
            )
            .into());
        }
        let source = table.source_read_facts().ok_or_else(|| {
            ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "Iceberg snapshot projection requires the original table observation",
            )
        })?;
        source.validate_owner(&owner)?;
        let observed =
            source.value::<IcebergObservedSourceReadFacts>(owner.catalog_name.as_str())?;
        let identifier = observed.access.identifier();
        if identifier.namespace().to_url_string() != table.identity.namespace.as_ref()
            || identifier.name() != table.identity.table.as_ref()
        {
            return Err(ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "Iceberg snapshot projection differs from its original table",
            )
            .into());
        }
        let metadata = observed.access.metadata();
        let Some(snapshot) = metadata.snapshot_by_id(snapshot_id) else {
            if observed.snapshots != crate::catalog::SnapshotLoading::All {
                return Err(ConnectorError::new(
                    ConnectorErrorKind::InvalidRequest,
                    "Iceberg snapshot ancestry requires a complete original observation",
                )
                .into());
            }
            return Ok(None);
        };
        let snapshot = super::keyed::view::project_snapshot_scope(
            snapshot,
            metadata.current_snapshot_id() == Some(snapshot_id),
            include_private_records,
        )?;
        for record in &snapshot.records {
            super::context::check_context(context)?;
            super::keyed::view::validate_record_binding(metadata, record)?;
        }
        super::context::check_context(context)?;
        Ok(Some(snapshot))
    }

    fn project_keyed_documents_from_observed(
        &self,
        request: &KeyedDocumentDefinitionRequest,
        table: &novarocks_connector_api::connector::ConnectorTableMetadata,
    ) -> Result<novarocks_connector_api::connector::KeyedDocumentView, KeyedDocumentReadError> {
        project_keyed_original(self, request, table)
    }

    fn observe_keyed_document_definition<'a>(
        &'a self,
        request: &'a KeyedDocumentDefinitionRequest,
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<
                    Output = Result<KeyedDocumentDefinition, KeyedDocumentReadError>,
                > + Send
                + 'a,
        >,
    > {
        Box::pin(async move {
            request.validate()?;
            if request.owner.catalog_name != self.descriptor().catalog_name
                || request.owner.incarnation != self.incarnation()
            {
                return Err(ConnectorError::new(
                    ConnectorErrorKind::InvalidRequest,
                    "keyed definition belongs to a different connector generation",
                )
                .into());
            }
            super::context::check_context(&request.context)?;
            let runtime = self.runtime();
            let table = match runtime
                .observe_table_original_for_request_with_snapshots_async(
                    &request.target.namespace,
                    &request.target.table,
                    &request.context,
                    crate::catalog::SnapshotLoading::Refs,
                )
                .await
            {
                Ok(table) => table.into_table(),
                Err(error) if error.kind() == ConnectorErrorKind::NotFound => {
                    let name = crate::catalog::CatalogTableName::new(
                        request.target.namespace.clone(),
                        request.target.table.clone(),
                    );
                    let view = runtime
                        .novarocks_catalog()
                        .view_exists_for_request(name, request.context.clone())
                        .await;
                    return Err(match view {
                        Ok(true) => ConnectorError::new(
                            ConnectorErrorKind::Unsupported,
                            format!(
                                "Relation '{}.{}.{}' is a view, not a materialized view",
                                request.target.catalog_name.as_str(),
                                request.target.namespace,
                                request.target.table,
                            ),
                        ),
                        Ok(false) => error,
                        Err(probe) if probe.kind() == ConnectorErrorKind::Unsupported => error,
                        Err(probe) => probe,
                    }
                    .into());
                }
                Err(error) => return Err(error.into()),
            };
            let keyed_request = KeyedDocumentObservationRequest {
                owner: request.owner.clone(),
                catalog_handle: request.catalog_handle.clone(),
                target: request.target.clone(),
                object_id: table_object_id(table.metadata())?,
                context: request.context.clone(),
            };
            let view = super::keyed::project_view(
                table.metadata(),
                &keyed_request,
                committed_version(&table)?,
            )?;
            let properties = crate::table_properties::table_definition_properties(
                table.metadata(),
                &request.context,
            )?;
            Ok(KeyedDocumentDefinition { view, properties })
        })
    }

    fn observe_full_keyed_documents(
        &self,
        request: novarocks_connector_api::connector::KeyedDocumentObservationRequest,
    ) -> Result<
        novarocks_connector_api::connector::FullKeyedDocumentView,
        novarocks_connector_api::connector::KeyedDocumentReadError,
    > {
        let table = load_keyed_table(self, &request, crate::catalog::SnapshotLoading::All)?;
        super::keyed::project_full_view(table.metadata(), &request, committed_version(&table)?)
    }

    fn observe_full_keyed_documents_async(
        &self,
        request: novarocks_connector_api::connector::KeyedDocumentObservationRequest,
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<
                    Output = Result<
                        novarocks_connector_api::connector::FullKeyedDocumentView,
                        novarocks_connector_api::connector::KeyedDocumentReadError,
                    >,
                > + Send
                + '_,
        >,
    > {
        Box::pin(async move {
            let table =
                load_keyed_table_async(self, &request, crate::catalog::SnapshotLoading::All)
                    .await?;
            super::keyed::project_full_view(table.metadata(), &request, committed_version(&table)?)
        })
    }

    fn decode_keyed_slot_change_evidence(
        &self,
        request: novarocks_connector_api::connector::KeyedDocumentObservationRequest,
        evidence: novarocks_connector_api::connector::ExternalMutationEvidence,
    ) -> Result<novarocks_connector_api::connector::UnknownCommitEvidence, ConnectorError> {
        decode_keyed_slot_evidence(self, &request, &evidence)
    }

    fn decode_mv_storage_reset_evidence(
        &self,
        request: novarocks_connector_api::connector::KeyedDocumentObservationRequest,
        evidence: novarocks_connector_api::connector::ExternalMutationEvidence,
    ) -> Result<novarocks_connector_api::connector::UnknownCommitEvidence, ConnectorError> {
        use crate::reconcile_payload::{IcebergMutationEvidenceTarget, decode_mutation_evidence};
        use novarocks_connector_api::connector::{
            KeyedSendRecord, KeyedSnapshotSend, MV_RESULT_DOCUMENT_OWNER,
            MV_STORAGE_RESET_RECORD_NAME, UnknownCommitEvidence, UnknownCommitIdentity,
        };
        request.validate()?;
        let invalid = |message| ConnectorError::new(ConnectorErrorKind::InvalidRequest, message);
        if evidence.descriptor() != self.descriptor()
            || evidence.incarnation() != self.incarnation()
            || request.owner.catalog_name != self.descriptor().catalog_name
            || request.owner.incarnation != self.incarnation()
            || evidence.schema_version()
                != crate::reconcile_payload::ICEBERG_MUTATION_EVIDENCE_VERSION
            || evidence.operation_kind() != "keyed-documents"
        {
            return Err(invalid(
                "MV storage reset evidence belongs to another connector or operation",
            ));
        }
        let payload = decode_mutation_evidence(evidence.connector_payload())
            .map_err(|message| ConnectorError::new(ConnectorErrorKind::CorruptData, message))?;
        let IcebergMutationEvidenceTarget::KeyedStorageReset {
            namespace,
            table,
            table_uuid,
            operation_id,
            asserted_parent,
            preselected_snapshot,
            record_envelope,
        } = payload.target
        else {
            return Err(invalid("evidence does not describe an MV storage reset"));
        };
        if namespace != request.target.namespace.as_ref()
            || table != request.target.table.as_ref()
            || table_uuid.as_bytes() != request.object_id.as_bytes().as_ref()
            || operation_id != evidence.operation_id().to_bytes()
            || asserted_parent.is_some_and(|parent| parent <= 0 || parent == preselected_snapshot)
            || preselected_snapshot <= 0
        {
            return Err(invalid(
                "MV storage reset evidence does not match its exact object and operation",
            ));
        }
        let key =
            super::keyed::keys::record_key(MV_RESULT_DOCUMENT_OWNER, MV_STORAGE_RESET_RECORD_NAME);
        let record = super::keyed::record::decode_record(&key, &record_envelope)?;
        if record.binding.is_none() || !record.payload.is_empty() {
            return Err(invalid(
                "MV storage reset evidence has no exact replacement binding",
            ));
        }
        Ok(UnknownCommitEvidence {
            asserted_parent,
            preselected_snapshot,
            identity: UnknownCommitIdentity::SnapshotSend(Box::new(KeyedSnapshotSend {
                target: request.object_id,
                operation_id: evidence.operation_id(),
                operation: novarocks_connector_api::connector::ConnectorSnapshotOperation::Delete,
                records: vec![KeyedSendRecord {
                    owner: record.owner,
                    name: record.name,
                    envelope: Bytes::from(record_envelope),
                }],
                repartition_effect: None,
                refresh_state_digest: None,
            })),
        })
    }

    fn resolve_keyed_commit(
        &self,
        request: novarocks_connector_api::connector::KeyedDocumentObservationRequest,
        evidence: novarocks_connector_api::connector::UnknownCommitEvidence,
    ) -> Result<novarocks_connector_api::connector::CommitConclusion, ConnectorError> {
        use super::keyed::resolution::{self, Resolution};
        let refs = self
            .observe_keyed_documents(request.clone())
            .map_err(keyed_read_error)?;
        match resolution::resolve(&refs, None, &evidence)? {
            Resolution::Conclusion(conclusion) => Ok(conclusion),
            Resolution::NeedFull => {
                let full = self
                    .observe_full_keyed_documents(request)
                    .map_err(keyed_read_error)?;
                match resolution::resolve(&refs, Some(&full), &evidence)? {
                    Resolution::Conclusion(conclusion) => Ok(conclusion),
                    Resolution::NeedFull => Err(ConnectorError::new(
                        ConnectorErrorKind::Internal,
                        "complete keyed commit observation requested another full load",
                    )),
                }
            }
        }
    }

    fn resolve_keyed_commit_async(
        &self,
        request: novarocks_connector_api::connector::KeyedDocumentObservationRequest,
        evidence: novarocks_connector_api::connector::UnknownCommitEvidence,
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<
                    Output = Result<
                        novarocks_connector_api::connector::CommitConclusion,
                        ConnectorError,
                    >,
                > + Send
                + '_,
        >,
    > {
        Box::pin(async move {
            use super::keyed::resolution::{self, Resolution};
            let refs = self
                .observe_keyed_documents_async(request.clone())
                .await
                .map_err(keyed_read_error)?;
            match resolution::resolve(&refs, None, &evidence)? {
                Resolution::Conclusion(conclusion) => Ok(conclusion),
                Resolution::NeedFull => {
                    let full = self
                        .observe_full_keyed_documents_async(request)
                        .await
                        .map_err(keyed_read_error)?;
                    match resolution::resolve(&refs, Some(&full), &evidence)? {
                        Resolution::Conclusion(conclusion) => Ok(conclusion),
                        Resolution::NeedFull => Err(ConnectorError::new(
                            ConnectorErrorKind::Internal,
                            "complete keyed commit observation requested another full load",
                        )),
                    }
                }
            }
        })
    }

    fn descriptor(&self) -> &CatalogConnectorBinding {
        self.descriptor()
    }

    fn incarnation(&self) -> LocalConnectorBindingEpoch {
        self.incarnation()
    }

    fn discover_documents(
        &self,
        request: ConnectorDocumentDiscoveryRequest,
    ) -> Result<ConnectorDocumentDiscoveryPage, ConnectorError> {
        super::discovery::discover(self, &request)
    }
}

fn project_aggregate_original(
    metadata: &crate::iceberg::spec::TableMetadata,
    location: Option<&str>,
    request: &KeyedDocumentObservationRequest,
    storage: &ConnectorTableObjectId,
    published: Option<i64>,
) -> Result<
    novarocks_connector_api::connector::ConnectorAggregateStateObservation,
    KeyedDocumentReadError,
> {
    validate_expected_object(&request.object_id, metadata)?;
    let version = committed_version_from_metadata(metadata, location)?;
    let current = super::keyed::project_view(metadata, request, version)?;
    super::keyed::aggregate_state::observe(metadata, current, storage, published, &request.context)
}

fn original_document_observation<'a>(
    storage: &super::create::IcebergDocumentStorage,
    request: &KeyedDocumentDefinitionRequest,
    table: &'a novarocks_connector_api::connector::ConnectorTableMetadata,
) -> Result<&'a crate::catalog_control::statistics::scoped_cpu::scoped_prepared_source::IcebergObservedSourceReadFacts, KeyedDocumentReadError>{
    use crate::catalog_control::statistics::scoped_cpu::scoped_prepared_source::IcebergObservedSourceReadFacts;

    request.validate()?;
    if request.owner.catalog_name != storage.descriptor().catalog_name
        || request.owner.incarnation != storage.incarnation()
        || request.target != table.identity
        || table.table.owner() != &request.owner.catalog_name
    {
        return Err(ConnectorError::new(
            ConnectorErrorKind::InvalidRequest,
            "keyed document projection differs from its admitted table or generation",
        )
        .into());
    }
    super::context::check_context(&request.context)?;
    let source = table.source_read_facts().ok_or_else(|| {
        ConnectorError::new(
            ConnectorErrorKind::InvalidRequest,
            "keyed document projection requires the original table observation",
        )
    })?;
    let observed = IcebergObservedSourceReadFacts::current(
        source,
        &request.owner,
        &request.target.namespace,
        &request.target.table,
    )?;
    Ok(observed)
}

fn project_keyed_original(
    storage: &super::create::IcebergDocumentStorage,
    request: &KeyedDocumentDefinitionRequest,
    table: &novarocks_connector_api::connector::ConnectorTableMetadata,
) -> Result<novarocks_connector_api::connector::KeyedDocumentView, KeyedDocumentReadError> {
    let observed = original_document_observation(storage, request, table)?;
    let metadata = observed.access.metadata();
    let (view, _) = super::keyed::view::project_observed_view(
        metadata,
        &KeyedDocumentObservationRequest {
            owner: request.owner.clone(),
            catalog_handle: request.catalog_handle.clone(),
            target: request.target.clone(),
            object_id: table_object_id(metadata)?,
            context: request.context.clone(),
        },
        committed_version_from_metadata(metadata, observed.access.metadata_location())?,
    )?;
    Ok(view)
}

fn original_layout_observation<'a>(
    storage: &super::create::IcebergDocumentStorage,
    admission: &novarocks_connector_api::connector::ConnectorDocumentManagementAdmission,
    table: &'a novarocks_connector_api::connector::ConnectorTableMetadata,
    context: &novarocks_connector_api::connector::ConnectorRequestContext,
) -> Result<&'a crate::catalog_control::statistics::scoped_cpu::scoped_prepared_source::IcebergObservedSourceReadFacts, ConnectorError>{
    use crate::catalog_control::statistics::scoped_cpu::scoped_prepared_source::IcebergObservedSourceReadFacts;

    if admission.owner().catalog_name != storage.descriptor().catalog_name
        || admission.owner().incarnation != storage.incarnation()
        || admission.target() != &table.identity
    {
        return Err(ConnectorError::new(
            ConnectorErrorKind::InvalidRequest,
            "Iceberg layout preparation differs from its admitted table or generation",
        ));
    }
    super::context::check_context(context)?;
    let source = table.source_read_facts().ok_or_else(|| {
        ConnectorError::new(
            ConnectorErrorKind::InvalidRequest,
            "Iceberg layout preparation requires the original table observation",
        )
    })?;
    IcebergObservedSourceReadFacts::current(
        source,
        admission.owner(),
        &table.identity.namespace,
        &table.identity.table,
    )
}

fn decode_keyed_slot_evidence(
    storage: &super::create::IcebergDocumentStorage,
    request: &novarocks_connector_api::connector::KeyedDocumentObservationRequest,
    evidence: &novarocks_connector_api::connector::ExternalMutationEvidence,
) -> Result<novarocks_connector_api::connector::UnknownCommitEvidence, ConnectorError> {
    use novarocks_connector_api::connector::{
        ConnectorSlotName, UnknownCommitEvidence, UnknownCommitIdentity,
    };
    request.validate()?;
    let invalid = |message| ConnectorError::new(ConnectorErrorKind::InvalidRequest, message);
    if evidence.descriptor() != storage.descriptor()
        || evidence.incarnation() != storage.incarnation()
        || request.owner.catalog_name != storage.descriptor().catalog_name
        || request.owner.incarnation != storage.incarnation()
        || evidence.schema_version() != crate::reconcile_payload::ICEBERG_MUTATION_EVIDENCE_VERSION
        || evidence.operation_kind() != "keyed-documents"
    {
        return Err(invalid(
            "slot evidence belongs to a different connector or operation kind",
        ));
    }
    let payload = crate::reconcile_payload::decode_mutation_evidence(evidence.connector_payload())
        .map_err(|message| ConnectorError::new(ConnectorErrorKind::CorruptData, message))?;
    use crate::reconcile_payload::IcebergMutationEvidenceTarget;
    let (
        namespace,
        table,
        table_uuid,
        operation_id,
        asserted_parent,
        preselected_snapshot,
        slots,
        storage,
    ) = match payload.target {
        IcebergMutationEvidenceTarget::KeyedSlotChange {
            namespace,
            table,
            table_uuid,
            operation_id,
            asserted_parent,
            preselected_snapshot,
            slots,
        } => (
            namespace,
            table,
            table_uuid,
            operation_id,
            asserted_parent,
            preselected_snapshot,
            slots,
            None,
        ),
        IcebergMutationEvidenceTarget::KeyedSlotStorageChange {
            namespace,
            table,
            table_uuid,
            operation_id,
            asserted_parent,
            preselected_snapshot,
            slots,
            effect_digest,
            request_fingerprint,
        } => (
            namespace,
            table,
            table_uuid,
            operation_id,
            asserted_parent,
            preselected_snapshot,
            slots,
            Some(UnknownCommitIdentity::SlotStorageEffect {
                effect_digest,
                request_fingerprint,
            }),
        ),
        _ => return Err(invalid("evidence does not describe a slot change")),
    };
    if namespace != request.target.namespace.as_ref()
        || table != request.target.table.as_ref()
        || table_uuid.as_bytes() != request.object_id.as_bytes().as_ref()
        || operation_id != evidence.operation_id().to_bytes()
        || slots.is_empty()
    {
        return Err(invalid(
            "slot evidence does not match its exact table object and operation",
        ));
    }
    let slots: Vec<_> = slots
        .into_iter()
        .map(|(owner, name)| ConnectorSlotName::try_new(owner, name))
        .collect::<Result<_, _>>()?;
    if slots.windows(2).any(|pair| pair[0] >= pair[1]) {
        return Err(invalid("slot evidence names are not strictly sorted"));
    }
    Ok(UnknownCommitEvidence {
        asserted_parent,
        preselected_snapshot,
        identity: storage.unwrap_or_else(|| UnknownCommitIdentity::SlotWriter {
            slot: slots[0].clone(),
        }),
    })
}

pub(crate) fn metadata_location(
    version: &ConnectorCommittedVersion,
) -> Result<String, ConnectorError> {
    let decoded: CommittedVersionV1 =
        serde_json::from_slice(version.payload()).map_err(|error| {
            ConnectorError::new(
                ConnectorErrorKind::CorruptData,
                format!("decode keyed observation version: {error}"),
            )
        })?;
    if decoded.version != 1 || decoded.current_snapshot_id != version.snapshot_id() {
        return Err(ConnectorError::new(
            ConnectorErrorKind::CorruptData,
            "invalid keyed observation version",
        ));
    }
    decoded.metadata_location.ok_or_else(|| {
        ConnectorError::new(
            ConnectorErrorKind::CorruptData,
            "full document observation has no metadata location",
        )
    })
}

pub(crate) fn keyed_read_error(
    error: novarocks_connector_api::connector::KeyedDocumentReadError,
) -> ConnectorError {
    match error {
        novarocks_connector_api::connector::KeyedDocumentReadError::Invalid(error) => error,
        legacy @ novarocks_connector_api::connector::KeyedDocumentReadError::LegacyFormat {
            ..
        } => ConnectorError::new(ConnectorErrorKind::Unsupported, legacy.to_string()),
    }
}

fn load_keyed_table(
    storage: &super::create::IcebergDocumentStorage,
    request: &novarocks_connector_api::connector::KeyedDocumentObservationRequest,
    mode: crate::catalog::SnapshotLoading,
) -> Result<crate::iceberg::table::Table, ConnectorError> {
    storage
        .runtime()
        .resources()
        .catalog_runtime()
        .block_on(load_keyed_table_async(storage, request, mode))
        .map_err(|message| ConnectorError::new(ConnectorErrorKind::Unavailable, message))?
}

async fn load_keyed_table_async(
    storage: &super::create::IcebergDocumentStorage,
    request: &novarocks_connector_api::connector::KeyedDocumentObservationRequest,
    mode: crate::catalog::SnapshotLoading,
) -> Result<crate::iceberg::table::Table, ConnectorError> {
    request.validate()?;
    if request.owner.catalog_name != storage.descriptor().catalog_name
        || request.owner.incarnation != storage.incarnation()
    {
        return Err(ConnectorError::new(
            ConnectorErrorKind::InvalidRequest,
            "keyed observation belongs to a different connector generation",
        ));
    }
    super::context::check_context(&request.context)?;
    // Both scopes are fresh observations. A cached All load cannot adjudicate
    // an unknown commit, and a partial load must never enter that cache.
    let table = storage
        .runtime()
        .observe_discovery_table_with_snapshots(
            &request.target.namespace,
            &request.target.table,
            &request.context,
            mode,
        )
        .await?
        .into_table();
    validate_expected_object(&request.object_id, table.metadata())?;
    Ok(table)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;
    fn metadata(properties: HashMap<String, String>) -> crate::iceberg::spec::TableMetadata {
        let schema = crate::iceberg::spec::Schema::builder()
            .with_fields(vec![std::sync::Arc::new(
                crate::iceberg::spec::NestedField::required(
                    1,
                    "id",
                    crate::iceberg::spec::Type::Primitive(
                        crate::iceberg::spec::PrimitiveType::Long,
                    ),
                ),
            )])
            .build()
            .unwrap();
        crate::iceberg::spec::TableMetadataBuilder::new(
            schema,
            crate::iceberg::spec::PartitionSpec::unpartition_spec(),
            crate::iceberg::spec::SortOrder::unsorted_order(),
            "memory://warehouse/table".to_string(),
            crate::iceberg::spec::FormatVersion::V2,
            properties,
        )
        .unwrap()
        .build()
        .unwrap()
        .metadata
    }

    #[test]
    fn exact_aggregate_state_load_distinguishes_absence_from_other_failures() {
        let missing = aggregate_state_load_error(ConnectorError::new(
            ConnectorErrorKind::NotFound,
            "table load reports absence",
        ));
        assert_eq!(
            missing.table_object_binding_failure(),
            Some(ConnectorTableObjectBindingFailure::Missing)
        );
        assert!(!missing.retryable_before_progress());

        for kind in [
            ConnectorErrorKind::PermissionDenied,
            ConnectorErrorKind::Cancelled,
            ConnectorErrorKind::DeadlineExceeded,
            ConnectorErrorKind::Unavailable,
            ConnectorErrorKind::CorruptData,
        ] {
            let original = ConnectorError::new(kind, "table load reports another failure");
            assert_eq!(aggregate_state_load_error(original.clone()), original);
        }
    }

    #[test]
    fn state_projection_keeps_the_original_t7_observation_after_t6_expires() {
        use crate::iceberg::TableUpdate;
        use crate::iceberg::spec::{
            FormatVersion, Operation, PartitionSpec, Schema, Snapshot, SnapshotReference,
            SnapshotRetention, SortOrder, Summary, TableMetadata, TableMetadataBuilder,
        };
        use novarocks_connector_api::connector::{
            ConnectorAggregateStateHistory, ConnectorRequestContext,
            aggregate_state_create_documents,
        };
        use novarocks_connector_types::{
            CatalogHandle, CatalogVersion, ConnectorTableIdentity, LocalConnectorBinding,
        };

        fn apply(metadata: TableMetadata, updates: Vec<TableUpdate>) -> TableMetadata {
            let mut builder = metadata.into_builder(None);
            for update in updates {
                builder = update.apply(builder).unwrap();
            }
            builder.build().unwrap().metadata
        }

        fn rewrite(metadata: TableMetadata, id: i64, operation: Operation) -> TableMetadata {
            let snapshot = Snapshot::builder()
                .with_snapshot_id(id)
                .with_parent_snapshot_id(metadata.current_snapshot_id())
                .with_sequence_number(metadata.next_sequence_number())
                .with_timestamp_ms(metadata.last_updated_ms() + 1)
                .with_manifest_list(format!("memory://warehouse/snap-{id}.avro"))
                .with_schema_id(metadata.current_schema_id())
                .with_row_range(metadata.next_row_id(), 0)
                .with_summary(Summary {
                    operation,
                    additional_properties: Default::default(),
                })
                .build();
            apply(
                metadata,
                vec![
                    TableUpdate::AddSnapshot { snapshot },
                    TableUpdate::SetSnapshotRef {
                        ref_name: "main".into(),
                        reference: SnapshotReference::new(
                            id,
                            SnapshotRetention::Branch {
                                min_snapshots_to_keep: None,
                                max_snapshot_age_ms: None,
                                max_ref_age_ms: None,
                            },
                        ),
                    },
                ],
            )
        }

        let storage = ConnectorTableObjectId::try_new(Bytes::from_static(
            b"00000000-0000-0000-0000-000000000003",
        ))
        .unwrap();
        let properties = crate::document_storage::keyed::write::create_properties(
            &aggregate_state_create_documents(&storage).unwrap(),
        )
        .unwrap();
        let original = TableMetadataBuilder::new(
            Schema::builder().build().unwrap(),
            PartitionSpec::unpartition_spec(),
            SortOrder::unsorted_order(),
            "memory://warehouse/state".into(),
            FormatVersion::V3,
            properties,
        )
        .unwrap()
        .build()
        .unwrap()
        .metadata;
        let six = rewrite(original, 6, Operation::Replace);
        let seven = rewrite(six, 7, Operation::Replace);
        let expired = apply(
            seven.clone(),
            vec![TableUpdate::RemoveSnapshots {
                snapshot_ids: vec![6],
            }],
        );
        let binding = LocalConnectorBinding::try_new(
            novarocks_connector_types::ConnectorName::parse("iceberg").unwrap(),
            "test",
            [1; 16],
            "test",
        )
        .unwrap();
        let mut request = KeyedDocumentObservationRequest {
            owner: binding.binding_key().clone(),
            catalog_handle: CatalogHandle::new(
                binding.binding_key().catalog_name.clone(),
                CatalogVersion::from_bytes([2; 32]),
            ),
            target: ConnectorTableIdentity {
                catalog_name: binding.binding_key().catalog_name.clone(),
                namespace: "ns".into(),
                table: "__novarocks_mv_state_test".into(),
            },
            object_id: table_object_id(&seven).unwrap(),
            context: ConnectorRequestContext::try_new(
                std::time::Instant::now() + std::time::Duration::from_secs(60),
                novarocks_resource_api::stop::StopSource::default().view(),
                novarocks_connector_types::testkit::statement_operation_identity(),
            )
            .unwrap(),
        };
        let before = project_aggregate_original(
            &seven,
            Some("memory://before"),
            &request,
            &storage,
            Some(6),
        )
        .unwrap();
        assert_eq!(before.current.current_snapshot, Some(7));
        assert_eq!(
            metadata_location(&before.current.metadata_version).unwrap(),
            "memory://before"
        );
        assert_eq!(before.history, ConnectorAggregateStateHistory::Unchanged);
        assert!(expired.snapshot_by_id(6).is_none());
        let after = project_aggregate_original(
            &expired,
            Some("memory://after"),
            &request,
            &storage,
            Some(5),
        )
        .unwrap();
        assert_eq!(after.history, ConnectorAggregateStateHistory::Incomplete);
        assert_ne!(
            after.current.metadata_version,
            before.current.metadata_version
        );
        let damaged = rewrite(expired, 8, Operation::Append);
        assert!(
            matches!(project_aggregate_original(&damaged, Some("memory://damaged"), &request, &storage, Some(7)),
                Err(KeyedDocumentReadError::Invalid(error)) if error.kind() == ConnectorErrorKind::CorruptData
            )
        );
        request.object_id = storage.clone();
        assert!(
            matches!(project_aggregate_original(&seven, Some("memory://before"), &request, &storage, Some(6)),
                Err(KeyedDocumentReadError::Invalid(error)) if error.table_object_binding_failure() == Some(ConnectorTableObjectBindingFailure::Replaced)
            )
        );
    }

    #[test]
    fn exact_object_validation_reports_a_typed_replacement() {
        let metadata = metadata(HashMap::new());
        let wrong = ConnectorTableObjectId::try_new(Bytes::from_static(b"replaced-table")).unwrap();
        let error = validate_expected_object(&wrong, &metadata).unwrap_err();
        assert_eq!(
            error.table_object_binding_failure(),
            Some(ConnectorTableObjectBindingFailure::Replaced)
        );
    }
}
