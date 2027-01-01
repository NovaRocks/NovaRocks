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

//! Backend-local Iceberg writers for the connector-neutral write stack.
//!
//! One driver owns one writer for its whole lifetime. A writer stages
//! artifacts and describes each one as an independent commit fragment; it has
//! no catalog client and no commit capability at all.
//!
//! Mutation writers materialize against their fixed read endpoint. A maintenance
//! writer repacks positions from the already selected input scan.

mod cleanup;
mod materialization;
use cleanup::UnsealedWriterCleanup;

use std::sync::Arc;
use std::time::Instant;

use arrow::record_batch::RecordBatch;
use novarocks_connector_api::connector::write_stack::{
    ConnectorBatchWriter, ConnectorCommitFragment, ConnectorOpenWriterRequest,
    ConnectorPreparedWriter, ConnectorPreparedWriterFinish, ConnectorWriteExecution,
    ConnectorWriteExecutionFactory, ConnectorWriterPhysicalContext,
};
use novarocks_connector_api::connector::{
    ConnectorExecutionResources, ConnectorRequestContext, ConnectorResourceClass,
    ConnectorResourceReservation,
};
use novarocks_connector_types::{
    CatalogHandle, CatalogProperties, ConnectorError, ConnectorErrorKind,
};

use crate::access_binding::IcebergReadBinding;
use crate::commit::data_writer::{
    StagedDataFile, StagedPathJournal, StreamingStagedDataFileWriter,
    staged_data_file_to_writer_report,
};
use crate::commit::frozen_write::{
    FrozenDataWriteFacts, PreparedFrozenWriteSchema, prepare_runtime_write_schema,
};
use crate::commit::report::{IcebergPartitionReport, partition_path_from_struct};
use crate::commit::write_stack::domain::{
    IcebergArtifactMetrics, IcebergArtifactPartition, IcebergCommitFragment,
    IcebergDataFileArtifact, IcebergEqualityDeleteFileArtifact, IcebergWriteBranch,
    IcebergWriterHandle,
};
use crate::commit::write_stack::equality_schema::equality_delete_target_from_recipe;
use crate::commit::write_stack::runtime::IcebergWriteAdapter;
use crate::delete_file::IcebergFileFormat;
use crate::write_descriptor::encode_partition_descriptor;

fn error(kind: ConnectorErrorKind, message: impl Into<String>) -> ConnectorError {
    ConnectorError::new(kind, message.into())
}

/// The backend write capability of one exact catalog generation.
pub struct IcebergWriteStackExecution {
    catalog_handle: CatalogHandle,
    adapter: IcebergWriteAdapter,
    binding: IcebergReadBinding,
}

impl IcebergWriteStackExecution {
    pub(crate) fn new(
        catalog_handle: CatalogHandle,
        adapter: IcebergWriteAdapter,
        binding: IcebergReadBinding,
    ) -> Self {
        Self {
            catalog_handle,
            adapter,
            binding,
        }
    }
}

pub(super) enum PreparedIcebergWriter {
    Data(PreparedFrozenWriteSchema),
    Equality {
        target: super::equality_schema::EqualityDeleteFileTarget,
        field_ids: Arc<[i32]>,
    },
    Materialized,
}

#[async_trait::async_trait]
impl ConnectorWriteExecution for IcebergWriteStackExecution {
    fn catalog_handle(&self) -> &CatalogHandle {
        &self.catalog_handle
    }

    fn prepare_writer(
        &self,
        original: novarocks_connector_api::connector::write_stack::ConnectorWriterHandle,
        _target: novarocks_connector_types::WriteTargetOrdinal,
        expected_schema: &arrow::datatypes::SchemaRef,
    ) -> Result<ConnectorPreparedWriter, ConnectorError> {
        let handle = self.adapter.writer_handle(&original)?;
        if handle.table().default_partition_spec_id() < 0 {
            return Err(error(
                ConnectorErrorKind::CorruptData,
                "Iceberg writer handle carries a negative partition spec id",
            ));
        }
        let state = match handle.branch() {
            IcebergWriteBranch::Data => {
                let recipe = handle.data().ok_or_else(|| {
                    error(
                        ConnectorErrorKind::CorruptData,
                        "Iceberg data writer handle carries no data branch recipe",
                    )
                })?;
                let target_schema_json = recipe
                    .target_schema_json()
                    .map(str::to_owned)
                    .ok_or_else(|| {
                        error(
                            ConnectorErrorKind::InvalidRequest,
                            "Iceberg data writer handle carries no frozen input schema",
                        )
                    })?;

                let facts = FrozenDataWriteFacts {
                    format_version: handle.table().format_version(),
                    table_location: handle.table().table_location().to_string(),
                    data_location: handle.table().data_location().to_string(),
                    target_partition_spec_id: handle.table().default_partition_spec_id(),
                    partition_source_column_names: recipe.partition_source_column_names().to_vec(),
                    partition_column_names: recipe.partition_column_names().to_vec(),
                    transform_exprs: recipe.transform_exprs().to_vec(),
                    target_schema_json,
                    parquet_row_group_size_bytes: handle.output().parquet_row_group_size_bytes(),
                    target_file_size_bytes: handle.output().target_file_size_bytes(),
                    max_partitions_per_writer: handle.output().max_partitions_per_writer(),
                };

                PreparedIcebergWriter::Data(
                    prepare_runtime_write_schema(expected_schema, &facts)
                        .map_err(|message| error(ConnectorErrorKind::InvalidRequest, message))?,
                )
            }
            IcebergWriteBranch::EqualityDelete => {
                let recipe = handle.equality().ok_or_else(|| {
                    error(
                        ConnectorErrorKind::CorruptData,
                        "Iceberg equality-delete writer handle carries no equality recipe",
                    )
                })?;
                PreparedIcebergWriter::Equality {
                    target: equality_delete_target_from_recipe(recipe, expected_schema)?,
                    field_ids: recipe.field_ids().into(),
                }
            }
            IcebergWriteBranch::PositionDelete | IcebergWriteBranch::DeletionVector => {
                PreparedIcebergWriter::Materialized
            }
        };
        Ok(ConnectorPreparedWriter::new(original, state))
    }

    async fn open_writer(
        &self,
        request: ConnectorOpenWriterRequest,
    ) -> Result<Box<dyn ConnectorBatchWriter>, ConnectorError> {
        // The adapter is the only door back to the connector domain, and it is
        // bound to this exact generation, so a handle minted by any other
        // generation cannot open a writer here.
        #[cfg(novarocks_dev_controls)]
        if let Some(slot) = self.binding.test_observation() {
            slot.operation_identity("writer", &request.context);
        }
        let prepared = request.prepared.clone();
        let handle = self.adapter.writer_handle(prepared.handle())?;
        let mut request = request;
        request.context = handle.table().bind_request(request.context);
        match self.adapter.prepared_writer(&prepared)? {
            PreparedIcebergWriter::Data(schema) => Ok(Box::new(IcebergDataStackWriter::open(
                self, handle, schema, request,
            )?)),
            PreparedIcebergWriter::Materialized => Ok(Box::new(
                materialization::MaterializedDeleteWriter::open(self, handle.clone(), request)?,
            )),
            PreparedIcebergWriter::Equality { target, field_ids } => {
                Ok(Box::new(IcebergEqualityDeleteStackWriter::open(
                    self,
                    handle,
                    target.clone(),
                    field_ids.clone(),
                    request,
                )?))
            }
        }
    }
}

/// Startup-sealed factory for the catalog-keyed backend write capability.
///
/// The adapter is minted here, from the exact catalog generation the properties
/// name, so a backend can never open a writer for a handle produced by another
/// generation.
#[derive(Clone)]
pub struct IcebergWriteStackExecutionFactory {
    binding: IcebergReadBinding,
}

impl IcebergWriteStackExecutionFactory {
    pub fn new(binding: IcebergReadBinding) -> Self {
        Self { binding }
    }
}

impl ConnectorWriteExecutionFactory for IcebergWriteStackExecutionFactory {
    fn build(
        &self,
        properties: &CatalogProperties,
    ) -> Result<Arc<dyn ConnectorWriteExecution>, ConnectorError> {
        let catalog_handle = properties.handle().clone();
        let binding = self.binding.bind_catalog(properties)?;
        let adapter = crate::commit::write_stack::runtime::build_write_adapter(
            novarocks_connector_types::ConnectorWriteBinding::new(
                catalog_handle.clone(),
                properties.connector_name().clone(),
            ),
        );
        Ok(Arc::new(IcebergWriteStackExecution::new(
            catalog_handle,
            adapter,
            binding,
        )))
    }
}

/// Attempt-local output naming.
///
/// The physical context is used for naming, logging, and failure localization
/// only. It never enters a commit fragment's identity, so replaying an attempt
/// under a new physical context cannot change what was or was not committed.
fn staged_path(
    handle: &IcebergWriterHandle,
    physical: &ConnectorWriterPhysicalContext,
    writer_instance: uuid::Uuid,
    partition_path: &str,
    sequence: u64,
    extension: &str,
) -> String {
    let base = format!(
        "{}/_staging/{}",
        handle.table().data_location().trim_end_matches('/'),
        uuid::Uuid::from_bytes(physical.execution_query_id())
    );
    let name = format!(
        "{}-{}-{:08x}-{:08x}-{writer_instance}-{:016x}.{extension}",
        handle.branch().as_str(),
        uuid::Uuid::from_bytes(physical.task_key()),
        physical.driver_id(),
        physical.writer_ordinal(),
        sequence
    );
    let partition = partition_path.trim_matches('/');
    if partition.is_empty() {
        format!("{base}/{name}")
    } else {
        format!("{base}/{partition}/{name}")
    }
}

/// Local deletion authority ends at successful sealing, before any fragment
/// escapes. A failed or interrupted finish remains owned and abortable.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum WriterLifecycle {
    Live,
    Finishing,
    Sealed,
    Aborting,
    Aborted,
}
impl WriterLifecycle {
    fn can_abort(self) -> bool {
        matches!(self, Self::Live | Self::Finishing | Self::Aborting)
    }
}

struct IcebergPreparedWriterFinish<'a> {
    lifecycle: &'a mut WriterLifecycle,
    fragments: &'a mut Vec<ConnectorCommitFragment>,
}

impl ConnectorPreparedWriterFinish for IcebergPreparedWriterFinish<'_> {
    fn fragments(&self) -> &[ConnectorCommitFragment] {
        self.fragments.as_slice()
    }

    fn seal(self: Box<Self>) -> Vec<ConnectorCommitFragment> {
        *self.lifecycle = WriterLifecycle::Sealed;
        std::mem::take(self.fragments)
    }
}

fn ensure_live(
    lifecycle: WriterLifecycle,
    context: &ConnectorRequestContext,
    what: &str,
) -> Result<(), ConnectorError> {
    if lifecycle != WriterLifecycle::Live {
        return Err(error(
            ConnectorErrorKind::InvalidRequest,
            format!("Iceberg {what} writer is already terminal"),
        ));
    }
    if context.is_cancelled() {
        return Err(error(
            ConnectorErrorKind::Cancelled,
            format!("Iceberg {what} writer was cancelled"),
        ));
    }
    if Instant::now() >= context.deadline() {
        return Err(error(
            ConnectorErrorKind::DeadlineExceeded,
            format!("Iceberg {what} writer deadline elapsed"),
        ));
    }
    Ok(())
}

fn managed_writer_io(
    binding: &IcebergReadBinding,
    handle: &IcebergWriterHandle,
    physical: ConnectorWriterPhysicalContext,
    written_bytes: Option<novarocks_connector_api::connector::ConnectorIoBytesRecorder>,
) -> Result<(crate::iceberg::io::FileIO, StagedPathJournal), ConnectorError> {
    let location = handle.table().data_location();
    if let Some(scope) = handle.creation_scope() {
        let journal = StagedPathJournal::managed().for_table(handle.table().table_location());
        let file_io = crate::fs_io::build_managed_file_io(
            location,
            binding.clone(),
            scope,
            physical,
            handle.output().file_format(),
            journal.clone(),
            written_bytes,
        )?;
        return Ok((file_io, journal));
    }
    binding.resolve_access(location).map_err(|cause| {
        error(
            ConnectorErrorKind::InvalidRequest,
            format!("resolve Iceberg staged output {location}: {cause}"),
        )
    })?;
    let journal = StagedPathJournal::default().for_table(handle.table().table_location());
    let tracked = (handle.branch() == IcebergWriteBranch::Data).then(|| journal.clone());
    let file_io = crate::fs_io::build_task_writer_file_io(binding.clone(), tracked, written_bytes);
    Ok((file_io, journal))
}

fn with_creation_receipt(
    fragment: IcebergCommitFragment,
    journal: &StagedPathJournal,
) -> Result<IcebergCommitFragment, ConnectorError> {
    let Some(path) = fragment.new_object_path() else {
        return Ok(fragment);
    };
    match journal
        .receipt(path)
        .map_err(|message| error(ConnectorErrorKind::CorruptData, message))?
    {
        Some(receipt) => fragment.try_with_creation(receipt),
        None => Ok(fragment),
    }
}

fn stage_data_error(cause: anyhow::Error) -> ConnectorError {
    if let Some(original) = cause
        .chain()
        .find_map(|error| error.downcast_ref::<ConnectorError>())
    {
        return original.clone();
    }
    error(
        ConnectorErrorKind::Internal,
        format!("stage Iceberg data artifact: {cause:#}"),
    )
}

fn stage_position_error(cause: anyhow::Error) -> ConnectorError {
    if let Some(original) = cause
        .chain()
        .find_map(|error| error.downcast_ref::<ConnectorError>())
    {
        return original.clone();
    }
    error(
        ConnectorErrorKind::Internal,
        format!("Stage Iceberg position artifact: {cause:#}"),
    )
}

/// The per-driver data-file writer.
struct IcebergDataStackWriter {
    sort_order_id: i32,
    adapter: IcebergWriteAdapter,
    writer: StreamingStagedDataFileWriter,
    resources: ConnectorExecutionResources,
    buffer_charge: Option<ConnectorResourceReservation>,
    request_context: ConnectorRequestContext,
    fragments: Vec<ConnectorCommitFragment>,
    staged_paths: StagedPathJournal,
    cleanup: UnsealedWriterCleanup,
    lifecycle: WriterLifecycle,
}

impl IcebergDataStackWriter {
    fn open(
        execution: &IcebergWriteStackExecution,
        handle: &IcebergWriterHandle,
        prepared: &PreparedFrozenWriteSchema,
        request: ConnectorOpenWriterRequest,
    ) -> Result<Self, ConnectorError> {
        let recipe = handle.data().ok_or_else(|| {
            error(
                ConnectorErrorKind::CorruptData,
                "Iceberg data writer handle carries no data branch recipe",
            )
        })?;
        let binding = execution.binding.for_request(request.context.clone());
        let resources = request.resources.ok_or_else(|| {
            error(
                ConnectorErrorKind::InvalidRequest,
                "Iceberg data writer requires its admitted Task resource ledger",
            )
        })?;
        let (file_io, staged_paths) = managed_writer_io(
            &binding,
            handle,
            request.physical,
            request.physical_written_bytes,
        )?;
        let context = prepared
            .open(file_io)
            .map_err(|message| error(ConnectorErrorKind::InvalidRequest, message))?;
        let cleanup = UnsealedWriterCleanup::new(
            binding,
            request.context.clone(),
            handle.table().data_location(),
        );
        Ok(Self {
            adapter: execution.adapter.clone(),
            sort_order_id: recipe.layout.order_id,
            writer: StreamingStagedDataFileWriter::new(
                context.with_file_layout(handle.output().compression(), recipe.layout.clone()),
                &staged_paths,
            )
            .map_err(stage_data_error)?
            .with_execution_resources(recipe.aggregate_state_sort_fields(), resources.clone())?,
            resources,
            buffer_charge: None,
            request_context: request.context,
            fragments: Vec::new(),
            staged_paths,
            cleanup,
            lifecycle: WriterLifecycle::Live,
        })
    }

    fn refresh_buffer_charge(&mut self) -> Result<(), ConnectorError> {
        let bytes = self.writer.buffered_bytes();
        if bytes == 0 {
            drop(self.buffer_charge.take());
        } else if let Some(charge) = &mut self.buffer_charge {
            match bytes.checked_sub(charge.bytes()) {
                Some(growth) => charge.try_grow(growth)?,
                None => charge.shrink_to(bytes)?,
            }
        } else {
            // The original Task ledger only opens nonempty reservations.
            self.buffer_charge = Some(
                self.resources
                    .try_reserve(ConnectorResourceClass::WriterState, bytes)?,
            );
        }
        Ok(())
    }

    fn record(&mut self, staged: Vec<StagedDataFile>) -> Result<(), ConnectorError> {
        for file in staged {
            let metadata = file.metadata.clone();
            let partition_spec = metadata
                .partition_spec_by_id(file.partition_spec_id)
                .ok_or_else(|| {
                    error(
                        ConnectorErrorKind::CorruptData,
                        format!(
                            "Iceberg staged data file references unknown partition spec {}",
                            file.partition_spec_id
                        ),
                    )
                })?;
            let (partition_path, null_fingerprint) =
                partition_path_from_struct(file.data_file.partition(), partition_spec)
                    .map_err(|message| error(ConnectorErrorKind::CorruptData, message))?;
            let descriptor = encode_partition_descriptor(
                file.data_file.partition(),
                file.partition_spec_id,
                metadata.as_ref(),
            )
            .map_err(|descriptor_error| {
                error(
                    ConnectorErrorKind::CorruptData,
                    descriptor_error.detail_message(),
                )
            })?;
            let partition = IcebergArtifactPartition::try_new(
                partition_path.clone(),
                null_fingerprint.clone(),
                file.partition_spec_id,
                descriptor,
            )?;
            let report = staged_data_file_to_writer_report(
                &file,
                IcebergPartitionReport {
                    partition_path,
                    null_fingerprint,
                    partition_spec_id: file.partition_spec_id,
                    partition_values: file.data_file.partition().clone(),
                },
                "parquet".to_string(),
                crate::delete_file::IcebergFileContent::Data,
            )
            .map_err(|message| error(ConnectorErrorKind::Internal, message))?;
            let metrics = IcebergArtifactMetrics::try_new(
                u64::try_from(report.file.record_count).map_err(|_| {
                    error(
                        ConnectorErrorKind::CorruptData,
                        "Iceberg staged data file record count is negative",
                    )
                })?,
                u64::try_from(report.file.file_size_in_bytes).map_err(|_| {
                    error(
                        ConnectorErrorKind::CorruptData,
                        "Iceberg staged data file size is negative",
                    )
                })?,
                report.file.split_offsets.clone().unwrap_or_default(),
                report.file.column_stats.clone(),
            )?;
            let artifact = IcebergDataFileArtifact::try_new(
                report.file.path.clone(),
                IcebergFileFormat::Parquet,
                partition,
                metrics,
                report.file.first_row_id,
            )?
            .with_sort_order(self.sort_order_id);
            let fragment = with_creation_receipt(
                IcebergCommitFragment::data_file(artifact),
                &self.staged_paths,
            )?;
            self.fragments
                .push(self.adapter.wrap_commit_fragment(fragment));
        }
        Ok(())
    }
}

#[async_trait::async_trait]
impl ConnectorBatchWriter for IcebergDataStackWriter {
    async fn append(&mut self, batch: RecordBatch) -> Result<(), ConnectorError> {
        ensure_live(self.lifecycle, &self.request_context, "data")?;
        if batch.num_rows() == 0 {
            return Ok(());
        }
        let write = self.writer.append(batch).await.map_err(stage_data_error);
        let charge = self.refresh_buffer_charge();
        write.and(charge)
    }

    async fn prepare_finish(
        &mut self,
    ) -> Result<Box<dyn ConnectorPreparedWriterFinish + '_>, ConnectorError> {
        ensure_live(self.lifecycle, &self.request_context, "data")?;
        self.lifecycle = WriterLifecycle::Finishing;
        let staged = self.writer.finish().await.map_err(stage_data_error);
        let charge = self.refresh_buffer_charge();
        let staged = staged?;
        charge?;
        self.record(staged)?;
        Ok(Box::new(IcebergPreparedWriterFinish {
            lifecycle: &mut self.lifecycle,
            fragments: &mut self.fragments,
        }))
    }

    async fn abort(&mut self) -> Result<(), ConnectorError> {
        if !self.lifecycle.can_abort() {
            return Ok(());
        }
        self.lifecycle = WriterLifecycle::Aborting;
        self.writer.close_for_abort();
        drop(self.buffer_charge.take());
        // The same unsealed journal activates the Connector's existing cleanup
        // phase once; Task stop still forbids append/finish work.
        self.cleanup.run(&self.staged_paths).await?;
        self.writer.complete_abort();
        self.fragments.clear();
        self.lifecycle = WriterLifecycle::Aborted;
        Ok(())
    }
}

/// The per-driver equality-delete writer.
///
/// It is a separate writer from the position-delete one because the two share
/// nothing but the word "delete": this one reads no old artifact, owns no data
/// file, and stages a Parquet file whose rows *are* the match key. Its Arrow
/// types come from the fragment's own frozen input schema; the handle carries
/// only the field ids and the type rendering the coordinator signed, and a
/// disagreement between them is a refusal rather than a coercion.
struct IcebergEqualityDeleteStackWriter {
    adapter: IcebergWriteAdapter,
    partition_spec_id: i32,
    request_context: ConnectorRequestContext,
    file_io: crate::iceberg::io::FileIO,
    staging_dir: String,
    writer_instance: uuid::Uuid,
    next_file: u64,
    target: super::equality_schema::EqualityDeleteFileTarget,
    resources: Option<ConnectorExecutionResources>,
    equality_field_ids: Arc<[i32]>,
    partition: IcebergArtifactPartition,
    fragments: Vec<ConnectorCommitFragment>,
    staged_paths: StagedPathJournal,
    cleanup: UnsealedWriterCleanup,
    lifecycle: WriterLifecycle,
}

impl IcebergEqualityDeleteStackWriter {
    fn open(
        execution: &IcebergWriteStackExecution,
        handle: &IcebergWriterHandle,
        target: super::equality_schema::EqualityDeleteFileTarget,
        equality_field_ids: Arc<[i32]>,
        request: ConnectorOpenWriterRequest,
    ) -> Result<Self, ConnectorError> {
        let binding = execution.binding.for_request(request.context.clone());
        let (file_io, staged_paths) = managed_writer_io(
            &binding,
            handle,
            request.physical,
            request.physical_written_bytes,
        )?;
        // One directory per query attempt, the same shape every other writer
        // stages into, so an abort has one prefix to clean.
        let staging_dir = format!(
            "{}/_staging/{}",
            handle.table().data_location().trim_end_matches('/'),
            uuid::Uuid::from_bytes(request.physical.execution_query_id())
        );
        // An equality delete is admitted only on an unpartitioned table, so its
        // artifact carries the empty partition of the table's default spec. The
        // coordinator still decodes that descriptor against the real metadata at
        // commit, which is what makes the emptiness checked rather than assumed.
        let partition = IcebergArtifactPartition::try_new(
            String::new(),
            String::new(),
            handle.table().default_partition_spec_id(),
            crate::write_descriptor::IcebergPartitionDescriptor { values: Vec::new() },
        )?;
        let cleanup = UnsealedWriterCleanup::new(
            binding,
            request.context.clone(),
            handle.table().data_location(),
        );
        Ok(Self {
            adapter: execution.adapter.clone(),
            partition_spec_id: handle.table().default_partition_spec_id(),
            request_context: request.context,
            file_io,
            staging_dir,
            writer_instance: uuid::Uuid::new_v4(),
            next_file: 0,
            target,
            resources: request.resources,
            equality_field_ids,
            partition,
            fragments: Vec::new(),
            staged_paths,
            cleanup,
            lifecycle: WriterLifecycle::Live,
        })
    }

    async fn cleanup(&mut self) -> Result<(), ConnectorError> {
        self.cleanup.run(&self.staged_paths).await
    }
}

#[async_trait::async_trait]
impl ConnectorBatchWriter for IcebergEqualityDeleteStackWriter {
    async fn append(&mut self, batch: RecordBatch) -> Result<(), ConnectorError> {
        ensure_live(self.lifecycle, &self.request_context, "equality-delete")?;
        if batch.num_rows() == 0 {
            return Ok(());
        }
        let ordinal = self.next_file;
        self.next_file = ordinal.checked_add(1).ok_or_else(|| {
            error(
                ConnectorErrorKind::Internal,
                "Iceberg equality-delete file ordinal overflow",
            )
        })?;
        let path = format!(
            "{}/equality-delete-{}-{ordinal:016x}.parquet",
            self.staging_dir, self.writer_instance,
        );
        let written = crate::commit::equality_delete_writer::write_equality_delete_file_journaled(
            &self.file_io,
            &path,
            self.partition_spec_id,
            self.target.clone(),
            batch,
            &self.staged_paths,
            self.resources.as_ref(),
        )
        .await
        .map_err(crate::commit::write_adaptation::WriteAdaptationError::into_connector_error)?;
        let Some(written) = written else {
            return Ok(());
        };
        let metrics = IcebergArtifactMetrics::try_new(
            written.record_count,
            written.file_size_in_bytes,
            Vec::new(),
            None,
        )?;
        let artifact = IcebergEqualityDeleteFileArtifact::try_new(
            written.path,
            self.partition.clone(),
            metrics,
            self.equality_field_ids.to_vec(),
        )?;
        let fragment = with_creation_receipt(
            IcebergCommitFragment::equality_delete_file(artifact),
            &self.staged_paths,
        )?;
        self.fragments
            .push(self.adapter.wrap_commit_fragment(fragment));
        Ok(())
    }

    async fn prepare_finish(
        &mut self,
    ) -> Result<Box<dyn ConnectorPreparedWriterFinish + '_>, ConnectorError> {
        ensure_live(self.lifecycle, &self.request_context, "equality-delete")?;
        self.lifecycle = WriterLifecycle::Finishing;
        Ok(Box::new(IcebergPreparedWriterFinish {
            lifecycle: &mut self.lifecycle,
            fragments: &mut self.fragments,
        }))
    }

    async fn abort(&mut self) -> Result<(), ConnectorError> {
        if !self.lifecycle.can_abort() {
            return Ok(());
        }
        self.lifecycle = WriterLifecycle::Aborting;
        self.cleanup().await?;
        self.fragments.clear();
        self.lifecycle = WriterLifecycle::Aborted;
        Ok(())
    }
}

#[cfg(test)]
mod seal_tests;
