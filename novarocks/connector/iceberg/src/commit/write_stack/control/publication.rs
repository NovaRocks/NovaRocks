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

//! Freeze once from admission; every catalog conflict prepares fresh metadata.

#[cfg(test)]
mod lineage;
mod managed_repartition;
pub(super) use managed_repartition::slot_matches;
mod materialized;
#[cfg(test)]
pub(crate) use materialized::observed_materialized_staging_fixture;
#[cfg(test)]
pub(in crate::commit::write_stack) use materialized::{
    MaterializedDeleteStep, observation_target_bytes,
};

use super::*;
#[cfg(test)]
use crate::catalog::error::CatalogCommitEvidence;
#[cfg(test)]
use crate::catalog::transaction::CommitProof;
#[cfg(test)]
use crate::commit::attempt::Publisher;
use crate::commit::attempt::observation::PublicationJournal;
use crate::commit::attempt::prepared::CatalogPublisher;
use crate::commit::attempt::{self, RetryPolicy};
#[cfg(test)]
use crate::commit::model::{
    AddedContent, ArtifactOrigin, ArtifactWriter, IcebergCleanupReport, PublicationOutcome,
    ReceivedPublication,
};
use crate::commit::model::{
    BaseIdentity, CleanupScope, CommitProtocol, FileChanges, FrozenRequest, ObjectIdentity,
    OperationIntent, OperationIntentParts, OperationToken, RequestShape, StartSnapshot,
    TableTarget, WriteSessionCommitProtocol, WriterSchemaSpec,
};
#[cfg(test)]
use crate::commit::operation::IcebergCommitAttempt;
use crate::commit::operation::{IcebergCommitOperation, OperationLimits};
#[cfg(test)]
use crate::commit::staging::StagingBase;
use crate::commit::staging::{PreparedChange, Preparer, StagedView};
use async_trait::async_trait;
use novarocks_connector_api::connector::{
    KeyedFullRefreshMarkers, read_stack::ConnectorMvTargetPartitionSelection,
};
#[cfg(test)]
use std::sync::Mutex;

fn admitted_publication_root(
    metadata: &TableMetadata,
    properties: &crate::document_storage::keyed::view::KeyedProperties,
    owner: &str,
    binding: novarocks_connector_api::connector::DocumentIdentity,
) -> Result<Option<novarocks_connector_api::connector::DocumentIdentity>, ConnectorError> {
    use crate::document_storage::{
        keyed::view::{parse_snapshot_records, reference_closure},
        observation::keyed_read_error,
    };

    let stored = properties.roots.get(owner);
    if let Some(snapshot) = metadata.current_snapshot()
        && stored.is_none_or(|root| root.dangling)
        && reference_closure(&properties.versions, Some(binding)).is_ok()
    {
        let records = parse_snapshot_records(&snapshot.summary().additional_properties, true)
            .map_err(keyed_read_error)?;
        let mut publications = records
            .iter()
            .filter(|record| record.owner == owner && record.name == "publication");
        if publications
            .next()
            .is_some_and(|record| record.binding == Some(binding))
            && publications.next().is_none()
        {
            // Current proves the admitted binding even when its GC root is
            // dangling. Guard that original property through every round.
            return Ok(stored.map(|root| root.identity));
        }
    }
    Ok(Some(binding))
}

fn format_error(error: ConnectorError) -> crate::iceberg::Error {
    crate::iceberg::Error::new(crate::iceberg::ErrorKind::DataInvalid, error.message())
        .with_source(error)
}

/// Project exactly the admitted writer facts using the frozen write-time
/// metadata. Compact and whole-set publication share this author.
pub(in crate::commit) fn written_file_with_historical_partition(
    fragment: &IcebergCommitFragment,
    metadata: &TableMetadata,
    historical_partition: Option<&crate::iceberg::spec::StructType>,
) -> Result<WrittenFile, ConnectorError> {
    let partition = fragment
        .partition()
        .ok_or_else(|| corrupt("Iceberg result has no written partition"))?;
    let partition_values = match historical_partition {
        Some(ty) => crate::write_descriptor::decode_partition_descriptor_with_type(
            partition.descriptor(),
            ty,
        )
        .map_err(|error| corrupt(error.detail_message()))?,
        None => decode_partition_values(partition, metadata)?,
    };
    let metrics = fragment
        .metrics()
        .ok_or_else(|| corrupt("Iceberg result has no written metrics"))?;
    let record_count = metrics.record_count();
    let file_size_in_bytes = metrics.file_size_in_bytes();
    let empty_stats = crate::commit::report::IcebergColumnStats::default();
    let stats = metrics.column_stats().unwrap_or(&empty_stats);
    let (
        format,
        content,
        referenced_data_file,
        first_row_id,
        content_offset,
        content_size,
        cardinality,
        equality_ids,
    ) = match fragment.artifact() {
        IcebergCommitArtifact::DataFile(file) => (
            DataFileFormat::Parquet,
            DataContentType::Data,
            None,
            file.first_row_id(),
            None,
            None,
            None,
            None,
        ),
        IcebergCommitArtifact::PositionDeleteFile(file) => (
            DataFileFormat::Parquet,
            DataContentType::PositionDeletes,
            Some(file.referenced_data_file().to_string()),
            None,
            None,
            None,
            None,
            None,
        ),
        IcebergCommitArtifact::DeletionVector(file) => (
            DataFileFormat::Puffin,
            DataContentType::PositionDeletes,
            Some(file.referenced_data_file().to_string()),
            None,
            Some(file.content_range().offset()),
            Some(file.content_range().size_in_bytes()),
            Some(file.cardinality()),
            None,
        ),
        // An equality delete names no data file: Iceberg matches it against
        // every row whose equality-column values agree, so the manifest carries
        // the field ids instead of a referenced path.
        IcebergCommitArtifact::EqualityDeleteFile(file) => (
            DataFileFormat::Parquet,
            DataContentType::EqualityDeletes,
            None,
            None,
            None,
            None,
            None,
            Some(file.equality_field_ids().to_vec()),
        ),
        IcebergCommitArtifact::FinalDelete(effect) => {
            let crate::commit::write_stack::domain::IcebergFinalDeleteKind::ReplacePositions(file) =
                effect.kind()
            else {
                return Err(invalid("Iceberg pure removal has no written artifact"));
            };
            (
                DataFileFormat::Puffin,
                DataContentType::PositionDeletes,
                Some(file.referenced_data_file().to_owned()),
                None,
                Some(file.content_range().offset()),
                Some(file.content_range().size_in_bytes()),
                Some(file.cardinality()),
                None,
            )
        }
    };
    Ok(WrittenFile {
        path: fragment.path().to_string(),
        format,
        content,
        partition_values,
        partition_spec_id: partition.partition_spec_id(),
        record_count,
        file_size_in_bytes,
        split_offsets: metrics.split_offsets().to_vec(),
        column_sizes: unsigned_counts(&stats.column_sizes)?,
        value_counts: unsigned_counts(&stats.value_counts)?,
        null_value_counts: unsigned_counts(&stats.null_value_counts)?,
        nan_value_counts: unsigned_counts(&stats.nan_value_counts)?,
        lower_bounds: decode_bounds(&stats.lower_bounds, metadata)?,
        upper_bounds: decode_bounds(&stats.upper_bounds, metadata)?,
        key_metadata: None,
        referenced_data_file,
        equality_ids,
        first_row_id,
        content_offset,
        content_size_in_bytes: content_size,
        cardinality,
    })
}

pub(in crate::commit) struct RewriteFileBacking {
    pub(in crate::commit) file: usize,
    pub(in crate::commit) partition: usize,
}

/// Quote the file backing before copying any decoded fragment member. The
/// same quote covers the SDK's mutable builder while it clones the final file.
pub(in crate::commit) fn rewrite_file_backing(
    fragment: &IcebergCommitFragment,
    metadata: &TableMetadata,
) -> Result<RewriteFileBacking, ConnectorError> {
    use std::alloc::Layout;

    use crate::iceberg::spec::{Datum, Literal, PrimitiveType};
    use novarocks_scalar_types::owned_resources::hashmap::fresh_table_layout;

    fn add(total: &mut usize, extra: usize) -> Result<(), ConnectorError> {
        *total = total.checked_add(extra).ok_or_else(|| {
            ConnectorError::new(
                ConnectorErrorKind::ResourceExhausted,
                "Iceberg rewrite file backing extent is unrepresentable",
            )
        })?;
        Ok(())
    }

    fn array<T>(count: usize) -> Result<usize, ConnectorError> {
        Layout::array::<T>(count)
            .map(|layout| layout.size())
            .map_err(|error| {
                ConnectorError::new(ConnectorErrorKind::ResourceExhausted, error.to_string())
            })
    }

    fn map<T>(count: usize) -> Result<usize, ConnectorError> {
        fresh_table_layout::<i32, T>(count)
            .map(|facts| facts.request_bytes_upper_bound)
            .map_err(|error| {
                ConnectorError::new(ConnectorErrorKind::ResourceExhausted, error.to_string())
            })
    }

    fn literal_bytes(ty: &PrimitiveType, raw: &[u8]) -> usize {
        match ty {
            PrimitiveType::String | PrimitiveType::Fixed(_) | PrimitiveType::Binary => raw.len(),
            _ => 0,
        }
    }

    let IcebergCommitArtifact::DataFile(file) = fragment.artifact() else {
        return Err(corrupt("Iceberg rewrite received a non-data addition"));
    };
    let source_partition = file.partition();
    if source_partition.partition_spec_id() != metadata.default_partition_spec_id() {
        return Err(corrupt(
            "Iceberg rewrite output does not match its frozen partition spec",
        ));
    }
    let values = &source_partition.descriptor().values;
    let partition_type = metadata.default_partition_type();
    if values.len() != partition_type.fields().len() {
        return Err(corrupt(
            "Iceberg rewrite partition width differs from its frozen spec",
        ));
    }
    let mut partition = array::<Option<Literal>>(values.len())?;
    for (value, field) in values.iter().zip(partition_type.fields()) {
        if value.is_null {
            continue;
        }
        let bytes = value
            .datum_bytes
            .as_deref()
            .ok_or_else(|| corrupt("Iceberg rewrite partition is missing its encoded value"))?;
        let ty = field
            .field_type
            .as_primitive_type()
            .ok_or_else(|| corrupt("Iceberg rewrite partition field type is not primitive"))?;
        add(&mut partition, literal_bytes(ty, bytes))?;
    }

    let mut file_bytes = fragment.path().len();
    add(&mut file_bytes, partition)?;
    let metrics = file.metrics();
    add(
        &mut file_bytes,
        array::<i64>(metrics.split_offsets().len())?,
    )?;
    if let Some(stats) = metrics.column_stats() {
        for counts in [
            &stats.column_sizes,
            &stats.value_counts,
            &stats.null_value_counts,
            &stats.nan_value_counts,
        ] {
            add(&mut file_bytes, map::<u64>(counts.len())?)?;
        }
        let schema = metadata.current_schema();
        for bounds in [&stats.lower_bounds, &stats.upper_bounds] {
            add(
                &mut file_bytes,
                map::<Datum>(projected_bounds(bounds).count())?,
            )?;
            for (&field_id, raw) in projected_bounds(bounds) {
                add(
                    &mut file_bytes,
                    literal_bytes(bound_type(schema, field_id)?, raw),
                )?;
            }
        }
    }
    Ok(RewriteFileBacking {
        file: file_bytes,
        partition,
    })
}

struct WriteRecipe<'a> {
    source: Arc<TableMetadata>,
    materialized: Option<Arc<materialized::MaterializedDeleteStep>>,
    fixed_mutation: bool,
    equality_delete: bool,
    session_protocol: WriteSessionCommitProtocol,
    writer: WriterSchemaSpec,
    state_output: Option<WriterSchemaSpec>,
    mv_dependencies: Option<crate::commit::model::MvRefreshDependencies>,
    rewrite_removals: Option<Arc<[crate::commit::model::FrozenEntry]>>,
    start: Option<StartSnapshot>,
    target: TableTarget,
    target_ref: String,
    dependencies: Vec<crate::commit::model::Dependency>,
    op_kind: CommitOpKind,
    summary: BTreeMap<String, String>,
    prefix: PreparedChange,
    output_facts: crate::write_codec::IcebergWrittenOutputFacts,
    keyed_documents: Option<novarocks_connector_api::connector::KeyedPublication>,
    full_refresh_markers: Option<KeyedFullRefreshMarkers>,
    partition_replace: Option<Arc<ConnectorMvTargetPartitionSelection>>,
    partition_removal_proof: Option<crate::commit::filter_delete::PartitionRemovalProof>,
    repartition: Option<managed_repartition::RepartitionPublication<'a>>,
}

enum LeadingStage {
    KeyedDocuments,
    FullRefreshDelete,
}

impl<'a> WriteRecipe<'a> {
    fn is_aggregate_state(&self) -> bool {
        matches!(
            self.session_protocol,
            WriteSessionCommitProtocol::RefreshMaterializedView(
                crate::commit::model::MvRefreshMode::AggregateState
            )
        )
    }

    fn leading_stage(&self) -> Option<LeadingStage> {
        if self.is_aggregate_state() {
            // The state slot uses the actual snapshot allocated by the data stage.
            None
        } else if self.op_kind == CommitOpKind::FullRefresh {
            Some(LeadingStage::FullRefreshDelete)
        } else if self.keyed_documents.is_some() {
            Some(LeadingStage::KeyedDocuments)
        } else {
            None
        }
    }

    fn freeze(
        handle: &'a IcebergWriteCommitSession,
        documents: Option<&novarocks_connector_api::connector::KeyedPublicationIntent>,
        context: &ConnectorRequestContext,
    ) -> Result<Self, ConnectorError> {
        use crate::commit::model::Dependency;
        let facts = handle.table();
        let source = Arc::clone(
            handle
                .source_metadata_ref()
                .ok_or_else(|| internal("Iceberg write lost its admitted source metadata"))?,
        );
        let fixed_mutation = handle.mutation_read().is_some();
        if let Some(recipe) = handle.mutation_read() {
            recipe.validate_loaded(facts, &source)?;
        }
        let mut summary = session_snapshot_properties_for_commit(handle)?;
        let keyed_documents = documents.map(|intent| intent.documents.clone());
        let full_refresh_markers = documents.and_then(|intent| intent.full_refresh_markers.clone());
        let partition_replace = documents.and_then(|intent| intent.partition_replace.as_ref());
        let partition_removal_proof = documents
            .and_then(|intent| intent.partition_removal.as_ref())
            .map(|evidence| {
                let declaration =
                    documents.expect("partition evidence comes from a document intent");
                let owner = declaration.declaration.admission().owner();
                evidence.payload().validate_owner(owner)?;
                let proof = evidence
                    .payload()
                    .value::<crate::commit::filter_delete::PartitionRemovalProof>(
                    owner.instance_id.as_str(),
                )?;
                if evidence.removed_rows() != proof.visible_rows()
                    || evidence.selection() != proof.selection()
                {
                    return Err(invalid(
                        "Iceberg partition removal row count differs from its proof",
                    ));
                }
                Ok(proof.as_ref().clone())
            })
            .transpose()?;
        let mut session_protocol = handle.commit_protocol();
        if let Some(selection) = partition_replace {
            use crate::commit::model::MvRefreshMode;
            if facts.base_snapshot_id() != Some(selection.snapshot_id())
                || !matches!(
                    session_protocol,
                    WriteSessionCommitProtocol::RefreshMaterializedView(MvRefreshMode::Full)
                )
            {
                return Err(invalid(
                    "Iceberg partition replacement lost its original main",
                ));
            }
            crate::typed_boundary::validate_mv_target_partition_selection(&source, selection)?;
            session_protocol = WriteSessionCommitProtocol::RefreshMaterializedView(
                MvRefreshMode::PartitionReplace,
            );
        }
        if let Some(intent) = documents {
            for (key, value) in crate::document_storage::keyed::record::publication_summary(intent)?
            {
                if summary.insert(key, value).is_some() {
                    return Err(invalid(
                        "keyed record conflicts with a provider summary field",
                    ));
                }
            }
        }
        let dependencies = vec![if handle.commit_op_kind() == CommitOpKind::FastAppend
            && handle.repartition().is_none()
            && handle.document_publication().is_none()
        {
            Dependency::NoRead
        } else {
            Dependency::RefUnchanged
        }];
        let mut prefix = if let Some(repartition) = handle.repartition() {
            repartition.prepared_change().clone()
        } else {
            PreparedChange::default()
        };
        let writer = WriterSchemaSpec {
            schema_id: facts.schema_id(),
            default_spec_id: facts.default_partition_spec_id(),
        };
        let state_output = handle.repartition().map(|prepared| {
            let metadata = prepared.prospective_metadata();
            WriterSchemaSpec {
                schema_id: metadata.current_schema_id(),
                default_spec_id: metadata.default_partition_spec_id(),
            }
        });
        // A legacy operation keeps its original stage assertions.
        if let WriteSessionCommitProtocol::Legacy = handle.commit_protocol() {
            prefix.requirements.extend(writer.requirements());
        }
        let target = TableTarget {
            ident: crate::iceberg::TableIdent::from_strs([facts.namespace(), facts.table_name()])
                .map_err(|e| invalid(e.to_string()))?,
            uuid: Some(source.uuid()),
        };
        let mv_dependencies = handle
            .document_publication()
            .map(|facts| {
                use crate::commit::model::MvRefreshDependencies;
                use crate::document_storage::{
                    keyed::view::parse_properties, observation::keyed_read_error,
                };
                let documents = keyed_documents.as_ref().ok_or_else(|| {
                    internal("Iceberg managed write lost its keyed publication document")
                })?;
                let observed = parse_properties(source.properties()).map_err(keyed_read_error)?;
                let declaration = facts.declaration();
                let mut roots: BTreeMap<_, _> = documents
                    .roots
                    .keys()
                    .map(|name| {
                        (
                            name.clone(),
                            observed.roots.get(name).map(|root| root.identity),
                        )
                    })
                    .collect();
                let mut slots = BTreeMap::new();
                if let Some(storage) = declaration.aggregate_state_storage() {
                    use novarocks_connector_api::connector::{
                        AGGREGATE_STATE_DOCUMENT_OWNER, AGGREGATE_STATE_OWNER_SLOT,
                        ConnectorSlotName,
                    };
                    crate::document_storage::keyed::aggregate_state::validate_owner(
                        &source,
                        &observed.slots,
                        storage,
                    )?;
                    use crate::document_storage::keyed::aggregate_state::latest_layout_binding;
                    let latest_layout = latest_layout_binding(&observed.slots)?;
                    let named_layout = observed.roots.get(AGGREGATE_STATE_DOCUMENT_OWNER)
                        .map(|root| root.identity);
                    if let Some((named, latest)) = named_layout.zip(latest_layout)
                        && named != latest
                    {
                        return Err(corrupt("Iceberg aggregate state latest slot and layout root disagree"));
                    }
                    if let Some(current) = named_layout.or(latest_layout)
                        && documents.roots.get(AGGREGATE_STATE_DOCUMENT_OWNER) != Some(&current)
                        && declaration.aggregate_state_layout().is_none()
                    {
                        return Err(invalid(
                            "Iceberg state publication requires its exact layout transition preview",
                        ));
                    }
                    let name = ConnectorSlotName::try_new(
                        AGGREGATE_STATE_DOCUMENT_OWNER,
                        AGGREGATE_STATE_OWNER_SLOT,
                    )?;
                    let slot = observed.slots.get(&name).ok_or_else(|| {
                        corrupt("Aggregate state write lost its admitted ownership slot")
                    })?;
                    let digest = slot.value.digest(&name, slot.writer);
                    slots.insert(name, Some(digest));
                }
                if let Some((owner, binding)) = declaration.expected_root() {
                    let root = admitted_publication_root(&source, &observed, owner, binding)?;
                    roots.insert(owner.to_owned(), root);
                    if declaration.aggregate_state_storage().is_none()
                        && (context.initiation()
                            == novarocks_connector_api::connector::ConnectorRequestInitiation::Background
                            || handle.repartition().is_some())
                    {
                        let name = novarocks_connector_api::connector::ConnectorSlotName::try_new(
                            owner,
                            "configuration",
                        )?;
                        let slot = observed.slots.get(&name).ok_or_else(|| {
                            corrupt("Managed refresh is missing its admitted configuration slot")
                        })?;
                        let digest = slot.value.digest(&name, slot.writer);
                        slots.insert(name, Some(digest));
                    }
                }
                if let Some(update) = declaration.slot_update() {
                    slots.insert(update.name().clone(), Some(update.expected_old()));
                }
                Ok::<_, ConnectorError>(MvRefreshDependencies { roots, slots })
            })
            .transpose()?;
        let repartition = managed_repartition::Effect::freeze(handle, &source)?;
        Ok(Self {
            source,
            materialized: None,
            fixed_mutation,
            equality_delete: handle.flavor()
                == crate::commit::write_stack::domain::IcebergWriteFlavor::EqualityDelete,
            session_protocol,
            writer,
            state_output,
            mv_dependencies,
            rewrite_removals: handle.frozen_rewrite_removals().cloned(),
            start: facts.base_snapshot_id().map(|id| StartSnapshot {
                snapshot_id: id,
                sequence_number: facts.base_sequence_number(),
            }),
            target,
            target_ref: facts.target_ref().to_string(),
            dependencies,
            op_kind: handle.commit_op_kind(),
            summary,
            prefix,
            output_facts: Default::default(),
            keyed_documents,
            full_refresh_markers,
            partition_replace: partition_replace.cloned().map(Arc::new),
            partition_removal_proof,
            repartition,
        })
    }

    async fn intent(
        &self,
        operation: &IcebergCommitOperation,
    ) -> crate::iceberg::Result<OperationIntent> {
        let mut removed = Vec::new();
        if let Some(step) = &self.materialized {
            let snapshot_id = self
                .start
                .ok_or_else(|| format_error(invalid("materialized write has no source snapshot")))?
                .snapshot_id;
            let source_io = operation.begin_attempt()?;
            removed = step
                .observe(
                    Arc::clone(&self.source),
                    snapshot_id,
                    &source_io,
                    operation.request_context(),
                )
                .await?;
        }
        let (dependencies, protocol) = match self.session_protocol {
            WriteSessionCommitProtocol::Legacy => {
                (self.dependencies.clone(), CommitProtocol::Legacy)
            }
            WriteSessionCommitProtocol::Append => (
                Vec::new(),
                CommitProtocol::Append {
                    output_spec_id: self.writer.default_spec_id,
                },
            ),
            WriteSessionCommitProtocol::RewriteFiles => (
                Vec::new(),
                CommitProtocol::RewriteFiles {
                    output_spec_id: self.writer.default_spec_id,
                    replaced: Arc::clone(self.rewrite_removals.as_ref().ok_or_else(|| {
                        format_error(internal("Iceberg rewrite lost its original removal facts"))
                    })?),
                },
            ),
            WriteSessionCommitProtocol::RefreshMaterializedView(mode) => (
                Vec::new(),
                CommitProtocol::MvRefresh {
                    mode,
                    admitted: self.mv_dependencies.clone().ok_or_else(|| {
                        format_error(internal("Iceberg refresh lost its admitted dependencies"))
                    })?,
                    writer: self.writer,
                },
            ),
            WriteSessionCommitProtocol::RowDelta(_) => {
                let window = operation.row_delta_check().ok_or_else(|| {
                    format_error(internal(
                        "Iceberg row-delta operation lost its frozen validation",
                    ))
                })?;
                (
                    Vec::new(),
                    CommitProtocol::RowDelta {
                        window: window.clone(),
                        writer: self.writer,
                    },
                )
            }
        };
        OperationIntent::new(OperationIntentParts {
            target: self.target.clone(),
            target_ref: self.target_ref.clone(),
            start: self.start,
            changes: FileChanges {
                added: Vec::new(),
                removed,
            },
            dependencies,
            protocol,
            shape: RequestShape::SnapshotProducing,
            summary: self.summary.clone(),
            token: operation.token(),
        })
        .and_then(|intent| {
            let intent = intent.with_compact_stage(self.leading_stage().as_slice().len())?;
            let intent = match &self.partition_replace {
                Some(selection) => {
                    let proof = self.partition_removal_proof.as_ref().ok_or_else(|| {
                        format_error(internal(
                            "Iceberg partition replacement has no visible removal evidence",
                        ))
                    })?;
                    intent
                        .with_partition_replace(Arc::clone(selection))?
                        .with_partition_removal_proof(proof.clone())?
                }
                None => intent,
            };
            Ok(
                if matches!(
                    self.session_protocol,
                    WriteSessionCommitProtocol::RefreshMaterializedView(_)
                ) || (matches!(self.session_protocol, WriteSessionCommitProtocol::Legacy)
                    && self.summary.keys().any(|key| {
                        key.starts_with(crate::document_storage::keyed::keys::RECORD_PREFIX)
                    }))
                {
                    intent.with_snapshot_loading(crate::catalog::SnapshotLoading::Refs)
                } else {
                    intent
                },
            )
        })
    }

    fn preparer(
        &self,
        operation: &IcebergCommitOperation,
    ) -> Result<Box<dyn Preparer>, ConnectorError> {
        if self.is_aggregate_state() && self.op_kind == CommitOpKind::FullRefresh {
            return Ok(Box::new(
                crate::commit::overwrite::CompactFullStateOverwrite {
                    operation: operation.clone(),
                    output: self.state_output,
                },
            ));
        }
        if let Some(step) = &self.materialized {
            return Ok(Box::new(Arc::clone(step)));
        }
        let stage = self.leading_stage().as_slice().len();
        if self.session_protocol.operation() == crate::commit::model::CommitOperation::Optimize {
            return Ok(Box::new(
                crate::commit::selected_rewrite::CompactRewritePreparer {
                    operation: operation.clone(),
                    stage,
                },
            ));
        }
        if self.equality_delete {
            return Ok(Box::new(
                crate::commit::row_delta::CompactEqualityDeletePreparer {
                    operation: operation.clone(),
                    stage,
                },
            ));
        }
        Ok(Box::new(
            crate::commit::fast_append::CompactFastAppendPreparer(operation.clone()),
        ))
    }
}

struct FullRefreshAppend<'a> {
    compact: crate::commit::fast_append::CompactFastAppendPreparer,
    repartition: Option<&'a managed_repartition::RepartitionPublication<'a>>,
}

#[async_trait]
impl Preparer for FullRefreshAppend<'_> {
    async fn prepare(
        &self,
        view: &StagedView<'_>,
        intent: &OperationIntent,
    ) -> crate::iceberg::Result<PreparedChange> {
        let (witness, slot) = if let Some(repartition) = self.repartition {
            let (witness, slot) = repartition.prepare_append(view, intent)?;
            (Some(witness), slot)
        } else {
            (None, None)
        };
        let mut append = self
            .compact
            .prepare_full_refresh(view, intent, witness)
            .await?;
        append.updates.extend(slot);
        Ok(append)
    }
}

impl crate::commit::dependency::RemovedDataFiles for materialized::MaterializedDeleteStep {
    fn removed_data_file(
        &self,
        path: &str,
    ) -> crate::iceberg::Result<crate::commit::conflict::CandidateFile<'_>> {
        let (metadata, spec_id, file) = self.observed_data_file(path)?;
        Ok(crate::commit::conflict::CandidateFile {
            metadata,
            spec_id,
            file,
        })
    }
}

struct KeyedPublicationPreparer {
    documents: novarocks_connector_api::connector::KeyedPublication,
    full_refresh: bool,
    full_refresh_markers: Option<KeyedFullRefreshMarkers>,
}
#[async_trait]
impl Preparer for KeyedPublicationPreparer {
    async fn prepare(
        &self,
        view: &StagedView<'_>,
        intent: &OperationIntent,
    ) -> crate::iceberg::Result<PreparedChange> {
        // Recompute closure on this attempt's actual refs base.
        // A concurrent metadata-only marker write may increase its byte size
        // without advancing main; the admitted source is not that base.
        use crate::document_storage::keyed::write::{
            aggregate_state_updates, publication_updates, publication_updates_from_snapshot,
        };
        let metadata = view.metadata();
        let rebuilt_documents;
        let documents = match &self.full_refresh_markers {
            Some(KeyedFullRefreshMarkers::ClearObserved { owner, names }) => {
                let mut documents = self.documents.clone();
                // Recompute this category's removals from exactly this round.
                documents
                    .markers_remove
                    .retain(|key| &key.owner != owner || !names.contains(&key.name));
                documents.markers_remove.extend(
                    crate::commit::mv_dispatch::observed_marker_keys(metadata, owner)?
                        .into_iter()
                        .filter(|key| names.contains(&key.name)),
                );
                rebuilt_documents = documents;
                &rebuilt_documents
            }
            _ => &self.documents,
        };
        let aggregate_state = matches!(
            intent.protocol(),
            CommitProtocol::MvRefresh {
                mode: crate::commit::model::MvRefreshMode::AggregateState,
                ..
            }
        );
        let prepared = if self.full_refresh || aggregate_state {
            // The staged append already names the new records. Validate the
            // actual attempt's preceding publication before adding their closure.
            let predecessor = view
                .round_parent()
                .map(|parent| {
                    metadata.snapshot_by_id(parent).ok_or_else(|| {
                        format_error(corrupt("Full refresh lost its round's parent snapshot"))
                    })
                })
                .transpose()?;
            if aggregate_state {
                aggregate_state_updates(metadata, predecessor.map(AsRef::as_ref), documents)
            } else {
                publication_updates_from_snapshot(
                    metadata,
                    predecessor.map(AsRef::as_ref),
                    documents,
                )
            }
        } else {
            publication_updates(metadata, documents)
        }
        .map_err(format_error)?;
        for (key, value) in &prepared.summary {
            if intent.summary().get(key) != Some(value) {
                return Err(format_error(invalid(
                    "keyed publication record differs from its frozen intent",
                )));
            }
        }
        Ok(PreparedChange {
            requirements: vec![],
            updates: prepared.updates,
        })
    }
}

struct FullRefreshDelete<'a> {
    delete: crate::commit::filter_delete::FilterDeletePreparer,
    markers: Option<&'a KeyedFullRefreshMarkers>,
}

#[async_trait]
impl Preparer for FullRefreshDelete<'_> {
    async fn prepare(
        &self,
        view: &StagedView<'_>,
        intent: &OperationIntent,
    ) -> crate::iceberg::Result<PreparedChange> {
        if let Some(KeyedFullRefreshMarkers::Fenced { owner, keys }) = self.markers {
            crate::commit::mv_dispatch::require_full_refresh_marker_keys(
                view.metadata(),
                owner,
                keys,
                intent.protocol().operation(),
            )?;
        }
        self.delete.prepare(view, intent).await
    }
}

pub(crate) struct WriteStatisticsPreparer {
    pub(crate) op_kind: CommitOpKind,
    pub(crate) drafts: Vec<novarocks_connector_api::connector::StatisticsArtifactDraft>,
}

#[async_trait]
impl Preparer for WriteStatisticsPreparer {
    async fn prepare(
        &self,
        view: &StagedView<'_>,
        intent: &OperationIntent,
    ) -> crate::iceberg::Result<PreparedChange> {
        // Partition replacements collect statistics over only the recomputed slice.
        if self.drafts.is_empty() || intent.protocol().is_partition_replace() {
            return Ok(PreparedChange::default());
        }
        let metadata = view.metadata();
        let snapshot = metadata
            .snapshot_for_ref(view.target_ref())
            .ok_or_else(|| {
                format_error(corrupt("Statistics preparation has no staged snapshot"))
            })?;
        let drafts = artifacts_for_staged_metadata(
            metadata,
            view.artifacts().file_io(),
            snapshot.parent_snapshot_id(),
            metadata,
            view.target_ref(),
            self.op_kind,
            self.drafts.clone(),
        )
        .await;
        view.artifacts().check_active()?;
        let drafts = drafts.map_err(format_error)?;
        let statistics = crate::stats_assembler::write_puffin_artifacts_allocated(
            view.artifacts(),
            snapshot.snapshot_id(),
            snapshot.sequence_number(),
            &drafts,
        )
        .await;
        view.artifacts().check_active()?;
        let statistics = statistics.map_err(|e| format_error(corrupt(e)))?;
        Ok(PreparedChange {
            requirements: vec![],
            updates: statistics
                .map(|statistics| crate::iceberg::TableUpdate::SetStatistics { statistics })
                .into_iter()
                .collect(),
        })
    }
}

pub(super) enum WritePublicationVerdict {
    KnownCommitted {
        effect: ExternalMutationEffect,
        receipt: ConnectorWriteReceipt,
        finalization: ExternalMutationFinalization,
        cleanup: novarocks_connector_api::connector::write_stack::ConnectorWriteCleanupState,
    },
    KnownUncommitted {
        failure: ConnectorMutationFailure,
        cleanup: ExternalMutationFinalization,
    },
    CommitUnknown {
        failure: ConnectorMutationFailure,
        evidence: ExternalMutationEvidence,
    },
}
impl WritePublicationVerdict {
    fn from_outcome(outcome: ExternalMutationOutcome<ConnectorWriteReceipt>) -> Self {
        match outcome {
            ExternalMutationOutcome::KnownCommitted {
                effect,
                receipt,
                finalization,
                cleanup,
            } => Self::KnownCommitted {
                effect,
                receipt,
                finalization,
                cleanup:
                    novarocks_connector_api::connector::write_stack::ConnectorWriteCleanupState::Observed(
                        cleanup,
                    ),
            },
            ExternalMutationOutcome::KnownUncommitted { failure, cleanup } => {
                Self::KnownUncommitted { failure, cleanup }
            }
            ExternalMutationOutcome::CommitUnknown { failure, evidence } => {
                Self::CommitUnknown { failure, evidence }
            }
        }
    }
    pub(super) fn into_completion(
        self,
    ) -> novarocks_connector_api::connector::write_stack::ConnectorWritePublicationCompletion {
        match self {
            Self::KnownCommitted { effect, receipt, finalization, cleanup } => {
                let mut canonical = novarocks_connector_api::connector::write_stack::ConnectorWritePublicationCompletion::from_committed_frontier(effect, receipt, finalization);
                let novarocks_connector_api::connector::write_stack::ConnectorWritePublicationCompletion::KnownCommitted { cleanup: original, .. } = &mut canonical else { unreachable!() };
                *original = cleanup;
                canonical
            },
            Self::KnownUncommitted { failure, cleanup } => novarocks_connector_api::connector::write_stack::ConnectorWritePublicationCompletion::KnownUncommitted { failure, cleanup },
            Self::CommitUnknown { failure, evidence } => novarocks_connector_api::connector::write_stack::ConnectorWritePublicationCompletion::CommitUnknown {
                failure, evidence, keyed_observation: None,
            },
        }
    }
}
pub(super) struct WritePublicationDispatch {
    pub(super) outcome: WritePublicationVerdict,
    pub(super) cleanup: Option<(
        IcebergCommitOperation,
        PublicationJournal<ConnectorWriteReceipt>,
    )>,
}
impl WritePublicationDispatch {
    fn settled(outcome: ExternalMutationOutcome<ConnectorWriteReceipt>) -> Self {
        Self {
            outcome: WritePublicationVerdict::from_outcome(outcome),
            cleanup: None,
        }
    }
}
pub(super) struct ReceivedOperation<'a> {
    operation: IcebergCommitOperation,
    journal: PublicationJournal<ConnectorWriteReceipt>,
    recipe: Result<WriteRecipe<'a>, ConnectorError>,
}

impl IcebergWriteSessionControl {
    pub(super) fn prepare_compact_operation<'a>(
        &self,
        handle: &'a IcebergWriteCommitSession,
        received: &mut IcebergReceiving,
        documents: Option<&novarocks_connector_api::connector::KeyedPublicationIntent>,
        context: &ConnectorRequestContext,
    ) -> Result<ReceivedOperation<'a>, ConnectorError> {
        let (operation, journal) =
            self.adopt_compact_operation(handle, received.compact_files(), context)?;
        let recipe = WriteRecipe::freeze(handle, documents, context).and_then(|mut recipe| {
            let validation = recipe
                .session_protocol
                .row_delta_isolation()
                .map(|isolation| {
                    let scope = received
                        .row_conflict_scope(&recipe.source)?
                        .ok_or_else(|| {
                            internal("Iceberg row-delta operation has no original conflict scope")
                        })?;
                    Ok::<_, ConnectorError>((isolation, scope))
                })
                .transpose()?;
            let files = received.take_compact_files();
            if (recipe.partition_replace.is_some()
                || (recipe.is_aggregate_state() && recipe.op_kind == CommitOpKind::FullRefresh))
                && files.has_delete_effects()
            {
                return Err(invalid(
                    "Iceberg full or partition replacement requires only appended data",
                ));
            }
            let stage = recipe.leading_stage().as_slice().len();
            recipe.output_facts.data_files = files.counts.data.files;
            recipe.output_facts.data_rows = files.counts.data.rows;
            recipe.output_facts.equality_delete_files = files.counts.equality_deletes.files;
            if files.counts.equality_deletes.files != 0 && !recipe.equality_delete {
                return Err(corrupt(
                    "Iceberg equality delete output has no equality delete session",
                ));
            }
            if files.has_position_effects() {
                if !recipe.fixed_mutation {
                    return Err(internal(
                        "Iceberg compact delete lost its fixed write endpoint",
                    ));
                }
                recipe.materialized =
                    Some(Arc::new(materialized::MaterializedDeleteStep::compact(
                        operation.clone(),
                        stage,
                        files.counts,
                    )));
                if recipe.source.format_version() == crate::iceberg::spec::FormatVersion::V2 {
                    recipe.output_facts.position_delete_files = files.counts.position_deletes.files;
                } else {
                    recipe.output_facts.deletion_vectors = files.counts.position_deletes.files;
                }
            }
            if let Some((isolation, scope)) = validation {
                let facts = crate::commit::row_delta_facts::extract(&files)?;
                let check = crate::commit::dependency::RowDeltaWindowCheck::new(
                    isolation,
                    Arc::new(scope),
                    Arc::clone(&facts.facts),
                    files.counts.data.files != 0,
                    files.counts.position_deletes.files != 0,
                );
                let source = recipe.materialized.as_ref().map(|step| {
                    let source: Arc<dyn crate::commit::dependency::RemovedDataFiles> = step.clone();
                    Arc::downgrade(&source)
                });
                operation
                    .hold_row_delta_validation(check, facts, source)
                    .map_err(|error| internal(error.to_string()))?;
            }
            operation
                .install_stage_new_files(
                    stage,
                    crate::commit::new_manifests::PendingNewFiles {
                        received: files,
                        source: handle.repartition().map_or_else(
                            || Arc::clone(&recipe.source),
                            |repartition| Arc::new(repartition.prospective_metadata().clone()),
                        ),
                        codec: super::super::codec::CompactFragmentCodec::for_adapter(
                            &self.adapter,
                        ),
                    },
                )
                .map_err(|error| internal(error.to_string()))?;
            Ok(recipe)
        });
        Ok(ReceivedOperation {
            operation,
            journal,
            recipe,
        })
    }

    pub(super) async fn dispatch_operation_async(
        &self,
        handle: &IcebergWriteCommitSession,
        prepared: ReceivedOperation<'_>,
        statistics: Vec<novarocks_connector_api::connector::StatisticsArtifactDraft>,
        publishes_documents: bool,
        context: &ConnectorRequestContext,
    ) -> WritePublicationDispatch {
        let ReceivedOperation {
            operation,
            journal,
            recipe,
        } = prepared;
        let recipe = match recipe {
            Ok(recipe) => recipe,
            Err(error) => {
                let error = if publishes_documents {
                    crate::document_storage::keyed::write::refusal_with_retained_bytes_async(
                        &self.runtime,
                        handle.table().namespace(),
                        handle.table().table_name(),
                        context,
                        error,
                    )
                    .await
                } else {
                    error
                };
                return WritePublicationDispatch::settled(
                    self.reject_operation(handle, &operation, error).await,
                );
            }
        };
        let aggregate_state = recipe.is_aggregate_state();
        let full_refresh = recipe.op_kind == CommitOpKind::FullRefresh && !aggregate_state;
        let data = if full_refresh {
            None
        } else {
            match recipe.preparer(&operation) {
                Ok(data) => Some(data),
                Err(error) => {
                    return WritePublicationDispatch::settled(
                        self.reject_operation(handle, &operation, error).await,
                    );
                }
            }
        };
        let policy = match RetryPolicy::from_properties(recipe.source.properties()) {
            Ok(policy) => policy,
            Err(error) => {
                return WritePublicationDispatch::settled(
                    self.reject_operation(handle, &operation, format_error_to_connector(error))
                        .await,
                );
            }
        };
        let template =
            match RecoveryTemplate::from_handle(&self.descriptor, self.key.incarnation, handle) {
                Ok(template) => template,
                Err(error) => {
                    return WritePublicationDispatch::settled(
                        self.reject_operation(handle, &operation, error).await,
                    );
                }
            };
        let preflight_journal = journal.clone();
        let receipt_partitioning = handle.repartition().map(|r| r.committed().clone());
        let receipt_output_facts = recipe.output_facts;
        let retained_evidence = handle.recovery_evidence_slot();
        let managed_effect = recipe.repartition.as_ref().map(|data| data.effect.clone());
        let preflight = Arc::new(
            move |request: &FrozenRequest, operation: &IcebergCommitOperation| {
                if let Some(effect) = &managed_effect {
                    effect.verify_request(request).map_err(format_error)?;
                }
                let evidence = template.encode(request, operation).map_err(format_error)?;
                *retained_evidence.lock().map_err(|_| {
                    format_error(internal("Iceberg retained evidence state poisoned"))
                })? = Some(evidence.clone());
                // Mandatory receipt facts are frozen before mutation becomes
                // possible. Catalog reload and row-count enrichment are optional.
                let receipt = match request.ref_snapshot_after(request.target_ref()) {
                    Some(snapshot) => {
                        let rows = if template.document_record_digest.is_some() {
                            let selected = request
                                .updates()
                                .iter()
                                .find_map(|update| match update {
                                    crate::iceberg::TableUpdate::AddSnapshot {
                                        snapshot: selected,
                                    } if selected.snapshot_id() == snapshot => Some(selected),
                                    _ => None,
                                })
                                .ok_or_else(|| {
                                    format_error(corrupt(
                                        "keyed write has no selected receipt snapshot",
                                    ))
                                })?;
                            publication_row_count(selected).map_err(format_error)?
                        } else {
                            None
                        };
                        crate::write_codec::connector_write_receipt_with_partitioning_and_output_facts(
                            snapshot, rows, receipt_partitioning.clone(), Some(receipt_output_facts),
                        ).map_err(|error| format_error(corrupt(error)))?
                    }
                    None => unprojected_committed_receipt(),
                };
                preflight_journal.record(evidence, receipt, request)
            },
        );
        let catalog = Arc::clone(self.runtime.novarocks_catalog());
        let publisher = journal.observe_prepared(Arc::new(CatalogPublisher {
            expected_table_uuid: None,
            catalog_operation: handle.flavor().catalog_operation(),
            catalog,
            ident: recipe.target.ident.clone(),
            target_ref: recipe.target_ref.clone(),
            operation: operation.token(),
            recovery_preflight: preflight,
        }));
        let stats = WriteStatisticsPreparer {
            op_kind: recipe.op_kind,
            drafts: statistics,
        };
        let output_facts = recipe.output_facts;
        let run_operation = operation.clone();
        let report = async move {
            let intent = match run_operation
                .runtime()
                .observe_preparation_async(
                    recipe.intent(&run_operation),
                    attempt::before_dispatch_failure,
                )
                .await
            {
                Ok(intent) => intent,
                Err(error) => {
                    return attempt::rejected(
                        &run_operation,
                        attempt::before_dispatch_failure(&error),
                    )
                    .await;
                }
            };
            let leading = recipe.leading_stage();
            let keyed = recipe
                .keyed_documents
                .map(|documents| KeyedPublicationPreparer {
                    documents,
                    full_refresh,
                    full_refresh_markers: recipe.full_refresh_markers,
                });
            let delete;
            let mut preparers: Vec<&dyn Preparer> = Vec::new();
            match leading {
                Some(LeadingStage::KeyedDocuments) => {
                    preparers.push(keyed.as_ref().expect("frozen keyed publication"));
                }
                Some(LeadingStage::FullRefreshDelete) => {
                    delete = FullRefreshDelete {
                        delete:
                            crate::commit::filter_delete::FilterDeletePreparer::for_full_refresh(),
                        markers: keyed
                            .as_ref()
                            .and_then(|keyed| keyed.full_refresh_markers.as_ref()),
                    };
                    preparers.push(&delete);
                }
                None => {}
            }
            let full_append;
            let data = match data.as_deref() {
                Some(data) => data,
                None => {
                    full_append = FullRefreshAppend {
                        compact: crate::commit::fast_append::CompactFastAppendPreparer(
                            run_operation.clone(),
                        ),
                        repartition: recipe.repartition.as_ref(),
                    };
                    &full_append
                }
            };
            let carried_statistics = if matches!(
                recipe.session_protocol,
                WriteSessionCommitProtocol::RewriteFiles
            ) {
                let Some(author) = handle.rewrite_payload_byte_author() else {
                    let failure = format_error(internal(
                        "Iceberg rewrite statistics lost its original Replace stage or byte author",
                    ));
                    return attempt::rejected(
                        &run_operation,
                        attempt::before_dispatch_failure(&failure),
                    )
                    .await;
                };
                Some(
                    crate::commit::statistics_carry::CarryForwardStatisticsPreparer::new(
                        &run_operation,
                        leading.as_slice().len(),
                        author,
                    ),
                )
            } else {
                None
            };
            preparers.push(data);
            if (full_refresh || aggregate_state)
                && let Some(keyed) = &keyed
            {
                preparers.push(keyed);
            }
            if let Some(carry) = &carried_statistics {
                preparers.push(carry);
            }
            preparers.push(&stats);
            attempt::run_to_committed_frontier(
                &run_operation,
                &intent,
                &recipe.prefix,
                &preparers,
                &publisher,
                policy,
            )
            .await
        }
        .await;
        // Before the first dispatch entry exists, the session itself retains
        // the complete original cleanup report. Nothing is encoded into a
        // second replay/terminal map, and no object list is reconstructed.
        let mut outcome = if journal.current_entry().is_none() {
            let cleanup = report.cleanup.finalization();
            handle.retain_early_cleanup(report.cleanup);
            match report.publication {
                crate::commit::model::PublicationOutcome::KnownUncommitted(failure) => {
                    WritePublicationVerdict::KnownUncommitted { failure, cleanup }
                }
                _ => unreachable!("publication without a dispatch entry is uncommitted"),
            }
        } else {
            match journal.project_retained_committed_frontier(report) {
                crate::commit::attempt::observation::RetainedPublicationProjection::Committed {
                    effect,
                    receipt,
                    finalization,
                } => WritePublicationVerdict::KnownCommitted {
                    effect,
                    receipt,
                    finalization,
                    cleanup:
                        novarocks_connector_api::connector::write_stack::ConnectorWriteCleanupState::Pending,
                },
                crate::commit::attempt::observation::RetainedPublicationProjection::Settled(
                    outcome,
                ) => WritePublicationVerdict::from_outcome(outcome),
            }
        };
        if let Some(evidence) = journal
            .current_entry()
            .and_then(|entry| journal.entry_evidence(entry))
            && let Err(error) = handle.retain_recovery_evidence(evidence)
        {
            // A local custody error cannot erase the journal's original
            // dispatch fact. Unknown retains its existing checked evidence.
            match &mut outcome {
                WritePublicationVerdict::KnownCommitted { finalization, .. } => {
                    *finalization = add_finalization_failure(finalization.clone(), error.message());
                }
                WritePublicationVerdict::KnownUncommitted { cleanup, .. } => {
                    *cleanup = add_finalization_failure(cleanup.clone(), error.message());
                }
                WritePublicationVerdict::CommitUnknown { .. } => {}
            }
        }
        let WritePublicationVerdict::KnownCommitted {
            cleanup,
            effect,
            receipt,
            mut finalization,
        } = outcome
        else {
            return WritePublicationDispatch {
                outcome,
                cleanup: None,
            };
        };
        let snapshot_id =
            journal
                .current_entry()
                .and_then(|entry| match journal.commit_outcome(entry) {
                    CatalogOutcome::KnownCommitted { receipt, .. } => receipt.snapshot_id,
                    _ => None,
                });
        let enriched = match snapshot_id {
            Some(snapshot_id) => {
                let rows = match receive_existing_finalization_context(
                    handle,
                    &journal,
                    journal
                        .current_entry()
                        .expect("committed write has a publication entry"),
                    context,
                    self.runtime.novarocks_catalog().evidence_policy(),
                ) {
                    Ok(finalization_context) => {
                        let _finalizing = journal
                            .current_entry()
                            .and_then(|entry| journal.finalization_activity(entry));
                        match self
                            .publication_row_count_async(handle, snapshot_id, &finalization_context)
                            .await
                        {
                            Ok(rows) => rows,
                            Err(error) => {
                                finalization =
                                    add_finalization_failure(finalization, error.message());
                                None
                            }
                        }
                    }
                    Err(error) => {
                        finalization = add_finalization_failure(finalization, error.message());
                        None
                    }
                };
                let (enriched, projection) = committed_write_receipt(
                    snapshot_id,
                    rows,
                    handle.repartition().map(|r| r.committed().clone()),
                    Some(output_facts),
                    finalization,
                );
                finalization = projection;
                enriched
            }
            None => receipt,
        };
        if let Some(entry) = journal.current_entry() {
            journal.record_entry_finalization(entry, finalization.clone());
        }
        WritePublicationDispatch {
            outcome: WritePublicationVerdict::KnownCommitted {
                cleanup,
                effect,
                receipt: enriched,
                finalization,
            },
            cleanup: Some((operation, journal)),
        }
    }

    fn adopt_compact_operation(
        &self,
        handle: &IcebergWriteCommitSession,
        compact: &super::super::receiving::ReceivedCompactFiles,
        context: &ConnectorRequestContext,
    ) -> Result<
        (
            IcebergCommitOperation,
            PublicationJournal<ConnectorWriteReceipt>,
        ),
        ConnectorError,
    > {
        let objects = compact
            .entries()
            .filter_map(|entry| entry.addition.as_ref())
            .map(|addition| ObjectIdentity::from_shared_path(Arc::clone(&addition.object_path)))
            .collect::<crate::iceberg::Result<BTreeSet<_>>>()
            .map_err(|error| corrupt(error.to_string()))?;
        self.adopt_operation_objects(handle, objects, context)
    }

    fn adopt_operation_objects(
        &self,
        handle: &IcebergWriteCommitSession,
        objects: BTreeSet<ObjectIdentity>,
        context: &ConnectorRequestContext,
    ) -> Result<
        (
            IcebergCommitOperation,
            PublicationJournal<ConnectorWriteReceipt>,
        ),
        ConnectorError,
    > {
        let operation = IcebergCommitOperation::new(
            OperationToken::from_write_session(handle.session_id()),
            handle.table().table_location(),
            self.runtime.resources().planning_binding().clone(),
            context.clone(),
            self.runtime.resources().catalog_runtime().clone(),
            OperationLimits::default(),
        )
        .map_err(|e| internal(e.to_string()))?;
        let journal = PublicationJournal::for_runtime(
            operation.token(),
            self.runtime.resources().catalog_runtime(),
        );
        for object in objects {
            operation
                .adopt_session_data(object)
                .map_err(|error| internal(error.to_string()))?;
        }
        // Publish the original owner only after adoption has completed, with
        // no asynchronous boundary or created side effect in between.
        handle.retain_publication(operation.clone(), journal.clone())?;
        Ok((operation, journal))
    }

    pub(super) async fn cleanup_received_set_async(
        &self,
        handle: &IcebergWriteCommitSession,
        received: IcebergReceiving,
        context: &ConnectorRequestContext,
    ) -> Result<ExternalMutationFinalization, ConnectorError> {
        if !matches!(
            handle.state()?,
            IcebergWriteSessionState::KnownUncommitted { .. }
        ) {
            return Err(invalid(
                "received write cleanup requires a proven uncommitted session",
            ));
        }
        // This is the original confirmed receiver won by the release or
        // refused finish. No ref/live-set scan or old reference grants deletion.
        let (operation, _) =
            self.adopt_compact_operation(handle, received.compact_files(), context)?;
        drop(received);
        let cleanup = {
            let mut original = std::pin::pin!(operation.cleanup(CleanupScope::EntireOperation));
            let report =
                std::future::poll_fn(|cx| std::future::Future::poll(original.as_mut(), cx)).await;
            let cleanup = report.finalization();
            // The exact report enters the original handle before the actual
            // cleanup F drops at this scope's end, including Drop unwind.
            handle.retain_early_cleanup(report);
            cleanup
        };
        handle.retain_cleanup(cleanup.clone());
        handle.retain_finalization(cleanup.clone());
        Ok(cleanup)
    }

    async fn reject_operation(
        &self,
        handle: &IcebergWriteCommitSession,
        operation: &IcebergCommitOperation,
        error: ConnectorError,
    ) -> ExternalMutationOutcome<ConnectorWriteReceipt> {
        self.reject_operation_failure(
            handle,
            operation,
            attempt::before_dispatch_failure(&format_error(error)),
        )
        .await
    }

    async fn reject_operation_failure(
        &self,
        handle: &IcebergWriteCommitSession,
        operation: &IcebergCommitOperation,
        failure: ConnectorMutationFailure,
    ) -> ExternalMutationOutcome<ConnectorWriteReceipt> {
        let report = operation.cleanup(CleanupScope::EntireOperation).await;
        let cleanup = report.finalization();
        handle.retain_early_cleanup(report);
        ExternalMutationOutcome::KnownUncommitted { failure, cleanup }
    }
}

fn format_error_to_connector(error: crate::iceberg::Error) -> ConnectorError {
    ConnectorError::new(ConnectorErrorKind::InvalidRequest, error.to_string())
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct RecoveryPayload {
    pub version: u16,
    pub session_id: String,
    pub table_ident: String,
    pub table_uuid: String,
    pub target_ref: String,
    pub op_kind: String,
    pub base_snapshot_id: Option<i64>,
    pub base_sequence_number: i64,
    pub staging_dir: String,
    pub document_record_digest: Option<[u8; 32]>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) publication_id: Option<[u8; 16]>,
    operation_id: [u8; 16],
    attempt: RecoveryAttempt,
    parent_snapshot_id: Option<i64>,
    metadata_location: String,
    published_snapshot_id: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) keyed_selection: Option<crate::commit::mv_dispatch::KeyedSnapshotSelection>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct RecoveryAttempt {
    ordinal: u32,
    nonce: [u8; 16],
}
impl From<crate::commit::model::AttemptToken> for RecoveryAttempt {
    fn from(token: crate::commit::model::AttemptToken) -> Self {
        Self {
            ordinal: token.ordinal(),
            nonce: token.nonce_bytes(),
        }
    }
}
struct RecoveryTemplate {
    descriptor: ConnectorInstanceDescriptor,
    incarnation: ProviderBindingEpoch,
    session_id: IcebergWriteSessionId,
    table_ident: String,
    table_uuid: String,
    target_ref: String,
    op_kind: String,
    base_snapshot_id: Option<i64>,
    base_sequence_number: i64,
    staging_dir: String,
    document_record_digest: Option<[u8; 32]>,
    publication_id: Option<[u8; 16]>,
}

impl RecoveryTemplate {
    fn from_handle(
        descriptor: &ConnectorInstanceDescriptor,
        incarnation: ProviderBindingEpoch,
        handle: &IcebergWriteCommitSession,
    ) -> Result<Self, ConnectorError> {
        Ok(Self {
            descriptor: descriptor.clone(),
            incarnation,
            session_id: handle.session_id(),
            table_ident: format!(
                "{}.{}",
                handle.table().namespace(),
                handle.table().table_name()
            ),
            table_uuid: handle.table().table_uuid().to_string(),
            target_ref: handle.table().target_ref().to_string(),
            op_kind: format!("{:?}", handle.commit_op_kind()),
            base_snapshot_id: handle.table().base_snapshot_id(),
            base_sequence_number: handle.table().base_sequence_number(),
            staging_dir: handle.staging_dir(),
            document_record_digest: handle.document_records_digest()?,
            publication_id: handle
                .document_publication()
                .map(|publication| publication.declaration().publication_id().to_bytes()),
        })
    }

    fn encode(
        &self,
        request: &FrozenRequest,
        operation: &IcebergCommitOperation,
    ) -> Result<ExternalMutationEvidence, ConnectorError> {
        if operation.token() != OperationToken::from_write_session(self.session_id)
            || request.artifacts().attempt().operation() != operation.token()
        {
            return Err(internal(
                "Recovery envelope operation differs from its frozen request",
            ));
        }
        let BaseIdentity::Existing {
            uuid,
            parent,
            metadata_location,
        } = request.base()
        else {
            return Err(invalid(
                "Existing write recovery cannot encode a create request",
            ));
        };
        if uuid.to_string() != self.table_uuid
            || request.target_ref() != self.target_ref
            || request.shape() != RequestShape::SnapshotProducing
        {
            return Err(invalid(
                "Recovery envelope target differs from its frozen request",
            ));
        }
        let keyed_selection = crate::commit::mv_dispatch::KeyedSnapshotSelection::frozen(request)
            .map_err(format_error_to_connector)?;
        if self.document_record_digest.is_some() && keyed_selection.is_none() {
            return Err(corrupt(
                "keyed recovery lost its selected snapshots and exact record identity",
            ));
        }
        let payload = RecoveryPayload {
            version: ICEBERG_WRITE_SESSION_EVIDENCE_VERSION,
            session_id: self.session_id.to_string(),
            table_ident: self.table_ident.clone(),
            table_uuid: self.table_uuid.clone(),
            target_ref: self.target_ref.clone(),
            op_kind: self.op_kind.clone(),
            base_snapshot_id: self.base_snapshot_id,
            base_sequence_number: self.base_sequence_number,
            staging_dir: self.staging_dir.clone(),
            document_record_digest: self.document_record_digest,
            publication_id: self.publication_id,
            operation_id: operation.token().to_bytes(),
            attempt: request.artifacts().attempt().into(),
            parent_snapshot_id: *parent,
            metadata_location: metadata_location.clone(),
            published_snapshot_id: request.ref_snapshot_after(&self.target_ref),
            keyed_selection,
        };
        payload.validate_facts(self)?;
        let bytes = serde_json::to_vec(&payload).map_err(|error| internal(error.to_string()))?;
        ExternalMutationEvidence::try_new(
            ICEBERG_WRITE_SESSION_EVIDENCE_VERSION,
            self.descriptor.clone(),
            self.incarnation,
            ConnectorMutationOperationId::from_bytes(self.session_id.to_bytes()),
            ICEBERG_WRITE_SESSION_OPERATION_KIND,
            Bytes::from(bytes),
        )
    }
}

impl RecoveryPayload {
    pub(super) fn names_publication(&self, snapshot: i64, parent: Option<i64>) -> bool {
        self.published_snapshot_id == Some(snapshot)
            && self.parent_snapshot_id == parent
            && self.base_snapshot_id == parent
    }

    pub(super) fn validate(
        &self,
        descriptor: &ConnectorInstanceDescriptor,
        incarnation: ProviderBindingEpoch,
        handle: &IcebergWriteCommitSession,
    ) -> Result<(), ConnectorError> {
        self.validate_facts(&RecoveryTemplate::from_handle(
            descriptor,
            incarnation,
            handle,
        )?)
    }
    fn validate_facts(&self, expected: &RecoveryTemplate) -> Result<(), ConnectorError> {
        if self.version != ICEBERG_WRITE_SESSION_EVIDENCE_VERSION
            || self.session_id != expected.session_id.to_string()
            || self.operation_id != expected.session_id.to_bytes()
            || self.table_ident != expected.table_ident
            || self.table_uuid != expected.table_uuid
            || self.target_ref != expected.target_ref
            || self.op_kind != expected.op_kind
            || self.base_snapshot_id != expected.base_snapshot_id
            || self.base_sequence_number != expected.base_sequence_number
            || self.staging_dir != expected.staging_dir
            || self.document_record_digest != expected.document_record_digest
            || self.publication_id != expected.publication_id
            || self.metadata_location.is_empty()
        {
            return Err(corrupt(
                "Iceberg recovery envelope disagrees with exact admitted session facts",
            ));
        }
        if let Some(selection) = &self.keyed_selection
            && (selection.table_uuid.to_string() != self.table_uuid
                || selection.parent != self.parent_snapshot_id
                || Some(selection.snapshot) != self.published_snapshot_id)
        {
            return Err(corrupt(
                "keyed recovery group disagrees with its exact round",
            ));
        }
        if uuid::Uuid::from_bytes(self.attempt.nonce).get_version_num() != 7 {
            return Err(corrupt("Iceberg recovery attempt has no UUIDv7 nonce"));
        }
        Ok(())
    }
}

#[cfg(test)]
mod recovery_tests {
    use super::*;
    use crate::commit::model::{ArtifactKind, Dependency};
    use crate::iceberg::spec::FormatVersion;
    use novarocks_connector_api::connector::ConnectorStopOwner;
    use novarocks_connector_types::{ConnectorInstanceId, ConnectorProviderId};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::{Duration, Instant};

    struct Fixture {
        directory: tempfile::TempDir,
        operation: IcebergCommitOperation,
        metadata: TableMetadata,
        template: RecoveryTemplate,
        _stop: ConnectorStopOwner,
    }
    impl Fixture {
        fn new() -> Self {
            let original = crate::commit::overwrite::preparer_tests::Fixture::new();
            let metadata = original.metadata(FormatVersion::V3);
            let directory = original.directory;
            let location = format!("file://{}", directory.path().display());
            let runtime = tokio::runtime::Handle::current();
            let binding = crate::access_binding::IcebergReadBinding::new(
                None,
                novarocks_fs::FsAccessResolver::new(),
                Arc::new(novarocks_fs::TokioFileIoRuntime::new(runtime.clone())),
                novarocks_fs::TokioRefreshExecutor::shared(runtime.clone()),
                Arc::new(novarocks_fs::TokioFileIoSpawner::new(runtime.clone())),
            );
            let stop = ConnectorStopOwner::new();
            let session_id = IcebergWriteSessionId::from_bytes([17; 16]);
            let operation = IcebergCommitOperation::new(
                OperationToken::from_write_session(session_id),
                location.clone(),
                binding,
                ConnectorRequestContext::try_new(
                    Instant::now() + Duration::from_secs(60),
                    stop.view(),
                    64 * 1024,
                    1024 * 1024,
                )
                .unwrap(),
                crate::resources::IcebergCatalogRuntime::new(runtime),
                OperationLimits::default(),
            )
            .unwrap();
            let template = RecoveryTemplate {
                descriptor: ConnectorInstanceDescriptor {
                    provider_id: ConnectorProviderId::parse("iceberg").unwrap(),
                    instance_id: ConnectorInstanceId::parse("recovery-test").unwrap(),
                },
                incarnation: ProviderBindingEpoch::from_bytes([29; 16]),
                session_id,
                table_ident: "db.t".into(),
                table_uuid: metadata.uuid().to_string(),
                target_ref: "main".into(),
                op_kind: "FastAppend".into(),
                base_snapshot_id: None,
                base_sequence_number: 0,
                staging_dir: location,
                document_record_digest: None,
                publication_id: None,
            };
            Self {
                directory,
                operation,
                metadata,
                template,
                _stop: stop,
            }
        }
        fn intent(&self) -> OperationIntent {
            let added = self
                .operation
                .artifacts()
                .unwrap()
                .into_iter()
                .filter_map(|record| {
                    matches!(
                        record.origin,
                        ArtifactOrigin::Received {
                            publishes: ReceivedPublication::ViaManifest
                        }
                    )
                    .then(|| {
                        AddedContent::new_logical_data(
                            crate::commit::overwrite::preparer_tests::data(
                                record.object.path(),
                                1,
                                crate::iceberg::spec::Struct::empty(),
                            ),
                            self.metadata.default_partition_spec_id(),
                        )
                        .unwrap()
                    })
                })
                .collect();
            self.intent_with_files(added)
        }
        fn intent_with_files(&self, added: Vec<AddedContent>) -> OperationIntent {
            OperationIntent::new(OperationIntentParts {
                target: TableTarget {
                    ident: crate::iceberg::TableIdent::from_strs(["db", "t"]).unwrap(),
                    uuid: Some(self.metadata.uuid()),
                },
                target_ref: "main".into(),
                start: None,
                changes: FileChanges {
                    added,
                    removed: Vec::new(),
                },
                dependencies: vec![Dependency::NoRead],
                protocol: crate::commit::model::CommitProtocol::Legacy,
                shape: RequestShape::SnapshotProducing,
                summary: BTreeMap::from([(
                    "novarocks.write.session.v1".into(),
                    self.template.session_id.to_string(),
                )]),
                token: self.operation.token(),
            })
            .unwrap()
        }
        fn adopt_entropy(&self) -> ObjectIdentity {
            let mut path = self.directory.path().to_path_buf();
            // Independent path segments exercise long, unrelated owned object locations.
            for _ in 0..3 {
                let segment: String = (0..3)
                    .map(|_| uuid::Uuid::new_v4().simple().to_string())
                    .collect();
                path.push(segment);
            }
            std::fs::create_dir_all(&path).unwrap();
            path.push(format!("{}.parquet", uuid::Uuid::new_v4().simple()));
            std::fs::write(&path, b"owned file").unwrap();
            let object = ObjectIdentity::new(format!("file://{}", path.display())).unwrap();
            self.operation.adopt_session_data(object.clone()).unwrap();
            object
        }
        fn adopt_random_file(&self) -> ObjectIdentity {
            let path = self.directory.path().join(format!(
                "novarocks-00000-{}.parquet",
                uuid::Uuid::new_v4().simple()
            ));
            std::fs::write(&path, b"owned file").unwrap();
            let object = ObjectIdentity::new(format!("file://{}", path.display())).unwrap();
            self.operation.adopt_session_data(object.clone()).unwrap();
            object
        }
        fn adopt(&self, ordinal: usize) -> ObjectIdentity {
            let path = self
                .directory
                .path()
                .join(format!("data-{ordinal:04}.parquet"));
            std::fs::write(&path, b"owned file").unwrap();
            let object = ObjectIdentity::new(format!("file://{}", path.display())).unwrap();
            self.operation.adopt_session_data(object.clone()).unwrap();
            object
        }
    }

    struct TestPublisher<'a> {
        fixture: &'a Fixture,
        dispatches: AtomicUsize,
        checked: Mutex<Option<ExternalMutationEvidence>>,
        commit: bool,
    }
    #[async_trait]
    impl Publisher for TestPublisher<'_> {
        async fn load_target(
            &self,
            _: &IcebergCommitAttempt,
        ) -> crate::iceberg::Result<StagingBase> {
            Ok(StagingBase::Existing {
                metadata: self.fixture.metadata.clone(),
                metadata_location: format!(
                    "file://{}/base.metadata.json",
                    self.fixture.directory.path().display()
                ),
            })
        }
        fn preflight_recovery(
            &self,
            request: &FrozenRequest,
            operation: &IcebergCommitOperation,
        ) -> crate::iceberg::Result<()> {
            *self.checked.lock().unwrap() = Some(
                self.fixture
                    .template
                    .encode(request, operation)
                    .map_err(format_error)?,
            );
            Ok(())
        }
        async fn dispatch_once(&self, request: FrozenRequest) -> CatalogOutcome<CommitProof> {
            self.dispatches.fetch_add(1, Ordering::SeqCst);
            if self.commit {
                return CatalogOutcome::committed(
                    CommitProof::applied(request.ref_snapshot_after(request.target_ref())),
                    ExternalMutationEffect::Applied,
                );
            }
            CatalogOutcome::unknown(
                "transport lost after issue",
                CatalogCommitEvidence::for_target("db.t"),
            )
        }
    }
    fn publisher(fixture: &Fixture) -> TestPublisher<'_> {
        TestPublisher {
            fixture,
            dispatches: AtomicUsize::new(0),
            checked: Mutex::new(None),
            commit: false,
        }
    }

    #[tokio::test]
    async fn large_owned_ledger_publishes_with_bounded_evidence_and_keeps_received_objects() {
        let fixture = Fixture::new();
        let objects: Vec<_> = (0..800).map(|_| fixture.adopt_entropy()).collect();
        let mut publisher = publisher(&fixture);
        publisher.commit = true;
        let report = attempt::run(
            &fixture.operation,
            &fixture.intent(),
            &PreparedChange::default(),
            &[&crate::commit::fast_append::FastAppendPreparer],
            &publisher,
            RetryPolicy::from_properties(fixture.metadata.properties()).unwrap(),
        )
        .await;
        assert!(
            matches!(report.publication, PublicationOutcome::Committed(_)),
            "{report:?}"
        );
        assert_eq!(publisher.dispatches.load(Ordering::SeqCst), 1);
        let checked = publisher.checked.lock().unwrap().clone().unwrap();
        assert!(
            checked.provider_payload().len()
                <= novarocks_connector_types::MAX_EXTERNAL_MUTATION_EVIDENCE_BYTES
        );
        let payload: RecoveryPayload = serde_json::from_slice(checked.provider_payload()).unwrap();
        payload.validate_facts(&fixture.template).unwrap();
        assert!(matches!(
            report.cleanup,
            IcebergCleanupReport::Complete { .. }
        ));
        assert!(fixture.operation.artifacts().unwrap().is_empty());
        assert!(objects.iter().all(|object| {
            std::path::Path::new(object.path().strip_prefix("file://").unwrap()).exists()
        }));
    }

    #[tokio::test]
    async fn recovery_evidence_size_is_independent_of_owned_object_count() {
        use crate::commit::staging::StagingEngine;
        let mut normalized = None;
        for count in [1, 1221] {
            let fixture = Fixture::new();
            let sessions: Vec<_> = (0..count).map(|_| fixture.adopt_random_file()).collect();
            let old_attempt = fixture.operation.begin_attempt().unwrap();
            let old_object = old_attempt.allocate(ArtifactKind::Statistics).unwrap();
            let operation_path = fixture.directory.path().join("operation-metadata.json");
            std::fs::write(&operation_path, b"operation metadata").unwrap();
            let operation_object =
                ObjectIdentity::new(format!("file://{}", operation_path.display())).unwrap();
            fixture
                .operation
                .adopt_operation_reference(operation_object.clone())
                .unwrap();
            let intent = fixture.intent();
            let current = fixture.operation.begin_attempt().unwrap();
            let mut engine = StagingEngine::begin(
                StagingBase::Existing {
                    metadata: fixture.metadata.clone(),
                    metadata_location: format!(
                        "file://{}/base.metadata.json",
                        fixture.directory.path().display()
                    ),
                },
                &intent,
                &current,
            )
            .unwrap();
            engine
                .stage(&crate::commit::fast_append::FastAppendPreparer)
                .await
                .unwrap();
            let request = engine.freeze().unwrap();
            let evidence = fixture
                .template
                .encode(&request, &fixture.operation)
                .unwrap();
            let payload: RecoveryPayload =
                serde_json::from_slice(evidence.provider_payload()).unwrap();
            payload.validate_facts(&fixture.template).unwrap();
            assert_eq!(
                serde_json::to_vec(&payload).unwrap(),
                evidence.provider_payload().as_ref()
            );
            assert!(
                evidence.provider_payload().len()
                    <= novarocks_connector_types::MAX_EXTERNAL_MUTATION_EVIDENCE_BYTES
            );
            let records = fixture.operation.artifacts().unwrap();
            assert_eq!(records.len(), count + 4);
            assert!(records.iter().any(|record| record.object == old_object
                && record.write_state == crate::commit::model::ArtifactWriteState::Allocated));
            assert!(
                records
                    .iter()
                    .any(|record| record.object == operation_object)
            );
            let mut value = serde_json::to_value(&payload).unwrap();
            for field in [
                "artifacts",
                "attempt_owned",
                "operation_references",
                "session_references",
            ] {
                assert!(value.get(field).is_none());
            }
            // These fields differ only because the two isolated owners have fresh identities.
            value["table_uuid"] = serde_json::json!("table-identity");
            value["staging_dir"] = serde_json::json!("staging-identity");
            value["metadata_location"] = serde_json::json!("base-identity");
            value["attempt"]["nonce"] = serde_json::to_value([0_u8; 16]).unwrap();
            value["published_snapshot_id"] = serde_json::json!(1);
            let bytes = serde_json::to_vec(&value).unwrap();
            match &normalized {
                None => normalized = Some(bytes),
                Some(expected) => assert_eq!(
                    &bytes, expected,
                    "owned file count cannot enlarge recovery facts"
                ),
            }
            assert!(sessions.iter().all(|object| {
                std::path::Path::new(object.path().strip_prefix("file://").unwrap()).exists()
            }));
        }
    }

    #[tokio::test]
    async fn unknown_envelope_preserves_old_attempt_and_complete_ownership_without_cleanup() {
        let fixture = Fixture::new();
        let session_object = fixture.adopt(0);
        let old_attempt = fixture.operation.begin_attempt().unwrap();
        let old_object = old_attempt.allocate(ArtifactKind::Statistics).unwrap();
        let operation_path = fixture.directory.path().join("operation-metadata.json");
        std::fs::write(&operation_path, b"operation metadata").unwrap();
        let operation_object =
            ObjectIdentity::new(format!("file://{}", operation_path.display())).unwrap();
        fixture
            .operation
            .adopt_operation_reference(operation_object.clone())
            .unwrap();
        let publisher = publisher(&fixture);
        let report = attempt::run(
            &fixture.operation,
            &fixture.intent(),
            &PreparedChange::default(),
            &[&crate::commit::fast_append::FastAppendPreparer],
            &publisher,
            RetryPolicy::from_properties(fixture.metadata.properties()).unwrap(),
        )
        .await;
        assert!(matches!(
            report.publication,
            PublicationOutcome::Unknown { .. }
        ));
        assert_eq!(publisher.dispatches.load(Ordering::SeqCst), 1);
        assert!(matches!(report.cleanup, IcebergCleanupReport::NotAttempted));
        let evidence = publisher.checked.lock().unwrap().clone().unwrap();
        let payload: RecoveryPayload = serde_json::from_slice(evidence.provider_payload()).unwrap();
        payload.validate_facts(&fixture.template).unwrap();
        assert_eq!(payload.operation_id, fixture.operation.token().to_bytes());
        assert_eq!(
            payload.attempt.ordinal,
            old_attempt.attempt_token().ordinal() + 1
        );
        let records = fixture.operation.artifacts().unwrap();
        let old = records
            .iter()
            .find(|record| record.object == old_object)
            .unwrap();
        assert_eq!(
            old.write_state,
            crate::commit::model::ArtifactWriteState::Allocated
        );
        assert!(
            matches!(old.origin, ArtifactOrigin::Produced { attempt, .. }
            if attempt == old_attempt.attempt_token())
        );
        assert!(
            records
                .iter()
                .any(|record| record.object == operation_object
                    && matches!(
                        record.origin,
                        ArtifactOrigin::Received {
                            publishes: ReceivedPublication::WithRequest
                        }
                    )
                    && record.write_state == crate::commit::model::ArtifactWriteState::Written)
        );
        assert!(
            std::path::Path::new(session_object.path().strip_prefix("file://").unwrap()).exists()
        );
        let mut tampered = payload.clone();
        tampered.base_sequence_number += 1;
        assert!(tampered.validate_facts(&fixture.template).is_err());
        let mut tampered = payload.clone();
        tampered.attempt.nonce = [0; 16];
        assert!(tampered.validate_facts(&fixture.template).is_err());
        let mut tampered = payload.clone();
        tampered.document_record_digest = Some([1; 32]);
        assert!(tampered.validate_facts(&fixture.template).is_err());
        let mut old_version = payload.clone();
        old_version.version -= 1;
        assert!(old_version.validate_facts(&fixture.template).is_err());
        let mut json = serde_json::to_value(&payload).unwrap();
        json["deleted_objects"] = serde_json::json!([]);
        assert!(serde_json::from_value::<RecoveryPayload>(json).is_err());
        let mut old_envelope = serde_json::to_value(&payload).unwrap();
        old_envelope["artifacts"] = serde_json::json!([]);
        assert!(serde_json::from_value::<RecoveryPayload>(old_envelope).is_err());
    }
}

#[cfg(test)]
mod keyed_preparation_tests {
    use super::*;
    use crate::commit::overwrite::preparer_tests::Fixture;
    use crate::iceberg::TableUpdate;
    use crate::iceberg::spec::FormatVersion;
    use bytes::Bytes;
    use novarocks_connector_api::connector::{
        ConnectorDocumentVersion, ConnectorMarkerKey, ConnectorMarkerValue,
        ConnectorSnapshotRecord, KeyedPublication,
    };
    use novarocks_connector_types::ConnectorDocumentFormat;
    use std::collections::{BTreeSet, HashMap};

    fn document(name: &str, bytes: usize) -> ConnectorDocumentVersion {
        ConnectorDocumentVersion::try_new(
            "novarocks.test",
            name,
            ConnectorDocumentFormat::try_new("novarocks.test", "fact", 1).unwrap(),
            vec![],
            Bytes::from(vec![b'x'; bytes]),
        )
        .unwrap()
    }
    fn publication(version: ConnectorDocumentVersion) -> KeyedPublication {
        KeyedPublication {
            records: vec![ConnectorSnapshotRecord {
                owner: "novarocks.test".into(),
                name: "publication".into(),
                binding: Some(version.identity()),
                payload: Bytes::from_static(b"result"),
            }],
            roots: BTreeMap::from([("novarocks.test".into(), version.identity())]),
            versions: vec![version],
            ..Default::default()
        }
    }
    fn intent(
        fixture: &Fixture,
        metadata: &TableMetadata,
        documents: &KeyedPublication,
    ) -> OperationIntent {
        OperationIntent::new(OperationIntentParts {
            target: TableTarget {
                ident: crate::iceberg::TableIdent::from_strs(["db", "t"]).unwrap(),
                uuid: Some(metadata.uuid()),
            },
            target_ref: "main".into(),
            start: None,
            changes: FileChanges::default(),
            dependencies: vec![crate::commit::model::Dependency::RefUnchanged],
            protocol: crate::commit::model::CommitProtocol::Legacy,
            shape: RequestShape::SnapshotProducing,
            summary: documents
                .records
                .iter()
                .map(|record| {
                    (
                        crate::document_storage::keyed::keys::record_key(
                            &record.owner,
                            &record.name,
                        ),
                        crate::document_storage::keyed::record::encode_record(record).unwrap(),
                    )
                })
                .collect(),
            token: fixture.operation.token(),
        })
        .unwrap()
    }

    fn marker(owner: &str, name: &str, binding: &str) -> ConnectorMarkerKey {
        ConnectorMarkerKey {
            owner: owner.into(),
            name: name.into(),
            binding: binding.into(),
        }
    }

    fn marker_properties(
        keys: &[ConnectorMarkerKey],
        content: &'static [u8],
    ) -> HashMap<String, String> {
        use crate::document_storage::keyed::{envelope::encode_marker, keys::marker_key};
        keys.iter()
            .map(|key| {
                let value = ConnectorMarkerValue {
                    format: ConnectorDocumentFormat::try_new(&key.owner, &key.name, 1).unwrap(),
                    content: Bytes::from_static(content),
                };
                (marker_key(key), encode_marker(key, &value).unwrap())
            })
            .collect()
    }

    #[tokio::test]
    async fn full_refresh_checks_frozen_marker_keys_before_staging_data() {
        use crate::commit::staging::StagingEngine;
        use novarocks_failure_types::{FailureProjection, connector_reason};
        let fixture = Fixture::new();
        let owner = "novarocks.mv";
        let pending = marker(owner, "pending", "old");
        let release = marker(owner, "pending-released", "old");
        let fresh_pending = marker(owner, "pending", "new");
        let foreign = marker("novarocks.other", "pending", "own");
        let keys = BTreeSet::from([pending.clone(), release.clone()]);
        let policy = KeyedFullRefreshMarkers::Fenced {
            owner: owner.into(),
            keys,
        };
        let round = |keys: &[ConnectorMarkerKey]| {
            fixture
                .metadata(FormatVersion::V2)
                .into_builder(None)
                .set_properties(marker_properties(keys, b"opaque round value"))
                .unwrap()
                .build()
                .unwrap()
                .metadata
        };
        let unchanged = round(&[pending.clone(), release.clone(), foreign.clone()]);
        crate::commit::mv_dispatch::require_full_refresh_marker_keys(
            &unchanged,
            owner,
            &BTreeSet::from([pending.clone(), release.clone()]),
            crate::commit::model::CommitOperation::RefreshMaterializedView,
        )
        .unwrap();

        let advanced = round(&[pending, release, foreign, fresh_pending]);
        let documents = publication(document("binding", 1));
        let intent = intent(&fixture, &advanced, &documents);
        // The first preparer is the same one used by managed FullRefresh.
        let prep = FullRefreshDelete {
            delete: crate::commit::filter_delete::FilterDeletePreparer::for_full_refresh(),
            markers: Some(&policy),
        };
        let attempt = fixture.operation.begin_attempt().unwrap();
        let mut engine = StagingEngine::begin(
            StagingBase::Existing {
                metadata: advanced,
                metadata_location: "file://advanced.metadata.json".into(),
            },
            &intent,
            &attempt,
        )
        .unwrap();
        let error = engine.stage(&prep).await.unwrap_err();
        let conflict = attempt::before_dispatch_failure(&error);
        assert_eq!(conflict.kind(), ConnectorMutationFailureKind::Conflict);
        assert!(fixture.operation.artifacts().unwrap().is_empty());
        let conflict = crate::commit::mv_dispatch::require_full_refresh_marker_keys(
            engine.metadata(),
            owner,
            &BTreeSet::new(),
            crate::commit::model::CommitOperation::RefreshMaterializedView,
        )
        .unwrap_err();
        assert_eq!(
            attempt::before_dispatch_failure(&conflict)
                .failure_fact()
                .reason(),
            connector_reason::ICEBERG_COMMIT_VALIDATION_CONFLICT
        );
    }

    #[tokio::test]
    async fn full_rebuild_clears_round_obligations_and_keeps_its_keyed_record() {
        use crate::commit::staging::StagingEngine;
        use crate::document_storage::keyed::{keys::marker_key, view::parse_snapshot_records};
        let fixture = Fixture::new();
        let owner = "novarocks.mv";
        let old = marker(owner, "pending", "gone");
        let pending = marker(owner, "pending", "new");
        let invalid = marker(owner, "invalid", "old");
        let release = marker(owner, "pending-released", "old");
        let foreign = marker("novarocks.other", "pending", "own");
        let retained = marker(owner, "needs-rebuild", "keep");
        let base = fixture
            .metadata(FormatVersion::V2)
            .into_builder(None)
            .set_properties(marker_properties(
                &[
                    pending.clone(),
                    invalid.clone(),
                    release.clone(),
                    foreign.clone(),
                    retained.clone(),
                ],
                b"opaque round value",
            ))
            .unwrap()
            .build()
            .unwrap()
            .metadata;
        let mut documents = publication(document("binding", 1));
        let recovery = ConnectorSnapshotRecord {
            owner: owner.into(),
            name: "recovery".into(),
            binding: None,
            payload: Bytes::from_static(b"original recovery evidence"),
        };
        documents.records.push(recovery.clone());
        documents.markers_remove.insert(old);
        let intent = intent(&fixture, &base, &documents);
        let attempt = fixture.operation.begin_attempt().unwrap();
        let mut engine = StagingEngine::begin(
            StagingBase::Existing {
                metadata: base,
                metadata_location: "file://advanced.metadata.json".into(),
            },
            &intent,
            &attempt,
        )
        .unwrap();
        engine
            .stage(&crate::commit::fast_append::FastAppendPreparer)
            .await
            .unwrap();
        engine
            .stage(&KeyedPublicationPreparer {
                documents,
                full_refresh: true,
                full_refresh_markers: Some(KeyedFullRefreshMarkers::ClearObserved {
                    owner: owner.into(),
                    names: ["invalid", "pending", "pending-released"]
                        .into_iter()
                        .map(str::to_owned)
                        .collect(),
                }),
            })
            .await
            .unwrap();
        let metadata = engine.metadata();
        let records = parse_snapshot_records(
            &metadata
                .current_snapshot()
                .unwrap()
                .summary()
                .additional_properties,
            true,
        )
        .unwrap();
        assert!(records.contains(&recovery));
        for removed in [pending, invalid, release] {
            assert!(!metadata.properties().contains_key(&marker_key(&removed)));
        }
        for retained in [foreign, retained] {
            assert!(metadata.properties().contains_key(&marker_key(&retained)));
        }
    }

    #[tokio::test]
    async fn keyed_publication_accepts_large_attempt_properties_before_writing_any_manifest() {
        use crate::commit::staging::StagingEngine;
        let fixture = Fixture::new();
        let mut base = fixture.metadata(FormatVersion::V2);
        let properties: HashMap<_, _> = (0..8)
            .map(|index| {
                let version = document(&format!("history-{index}"), 30_000);
                (
                    crate::document_storage::keyed::keys::version_key(version.identity()),
                    crate::document_storage::keyed::envelope::encode_version(&version).unwrap(),
                )
            })
            .collect();
        assert!(
            properties
                .iter()
                .map(|(k, v)| k.len() + v.len())
                .sum::<usize>()
                > 256 * 1024
        );
        base = base
            .into_builder(None)
            .set_properties(properties.clone())
            .unwrap()
            .build()
            .unwrap()
            .metadata;
        let documents = publication(document("new-binding", 1));
        let version = &documents.versions[0];
        let version_key = crate::document_storage::keyed::keys::version_key(version.identity());
        let version_value =
            crate::document_storage::keyed::envelope::encode_version(version).unwrap();
        let root_key = crate::document_storage::keyed::keys::root_key("novarocks.test");
        let root_value = version.identity().to_hex();
        let intent = intent(&fixture, &base, &documents);
        let attempt = fixture.operation.begin_attempt().unwrap();
        let mut engine = StagingEngine::begin(
            StagingBase::Existing {
                metadata: base,
                metadata_location: "file://base.metadata.json".into(),
            },
            &intent,
            &attempt,
        )
        .unwrap();
        engine
            .stage(&KeyedPublicationPreparer {
                documents,
                full_refresh: false,
                full_refresh_markers: None,
            })
            .await
            .expect("large existing private properties do not prevent keyed preparation");
        for (key, value) in properties {
            assert_eq!(engine.metadata().properties().get(&key), Some(&value));
        }
        assert_eq!(
            engine.metadata().properties().get(&version_key),
            Some(&version_value)
        );
        assert_eq!(
            engine.metadata().properties().get(&root_key),
            Some(&root_value)
        );
        assert!(fixture.operation.artifacts().unwrap().is_empty());
    }

    #[tokio::test]
    async fn keyed_publication_stages_records_directly_and_reasserts_the_current_binding() {
        use crate::commit::staging::StagingEngine;
        let fixture = Fixture::new();
        let base = fixture.metadata(FormatVersion::V2);
        let documents = publication(document("binding", 1));
        let intent = intent(&fixture, &base, &documents);
        let attempt = fixture.operation.begin_attempt().unwrap();
        let mut engine = StagingEngine::begin(
            StagingBase::Existing {
                metadata: base,
                metadata_location: "file://base.metadata.json".into(),
            },
            &intent,
            &attempt,
        )
        .unwrap();
        engine
            .stage(&KeyedPublicationPreparer {
                documents: documents.clone(),
                full_refresh: false,
                full_refresh_markers: None,
            })
            .await
            .unwrap();
        engine
            .stage(&crate::commit::fast_append::FastAppendPreparer)
            .await
            .unwrap();
        let snapshot = engine.metadata().current_snapshot().unwrap();
        assert_eq!(
            snapshot.summary().operation,
            crate::iceberg::spec::Operation::Append
        );
        assert_eq!(
            snapshot.summary().additional_properties["novarocks.doc.v2.record.novarocks.test~publication"],
            format!("2.{}.cmVzdWx0", documents.versions[0].identity().to_hex())
        );
        assert!(
            !snapshot
                .summary()
                .additional_properties
                .keys()
                .any(|key| crate::document_storage::keyed::keys::is_legacy_key(key))
        );
        let frozen = engine.freeze().unwrap();
        assert_eq!(frozen.artifacts().references().len(), 1);
        let writes: Vec<_> = frozen
            .updates()
            .iter()
            .filter_map(|update| match update {
                TableUpdate::SetProperties { updates } => Some(updates),
                _ => None,
            })
            .collect();
        assert_eq!(writes.len(), 1);
        assert_eq!(writes[0].len(), 2); // one immutable version and this owner's root
    }
}
