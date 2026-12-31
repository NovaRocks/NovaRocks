// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

// Design: ADR-0235 (docs/adr/ADR-0235-iceberg-write-layout-and-data-plane-capacity.md)

//! One driver's real partition writers, retained across input pages and close waits.
use super::sorted_runs::{FileSort, SortBuffer, SortTail};
use super::{
    IcebergDataFileWriterBuilder, PartitionRows, StagedDataFile, StagedPathJournal,
    StagedWriteContext, StagedWriteProgress, retag_data_file_partition_spec_id,
    row_group_write_batch_rows,
};
use crate::iceberg::{
    spec::{DataFile, PartitionKey, Struct},
    writer::{CurrentFileStatus, IcebergWriter, IcebergWriterBuilder},
};
use anyhow::{Context, Result, ensure};
use arrow::record_batch::RecordBatch;
use novarocks_connector_api::connector::ConnectorExecutionResources;
use novarocks_connector_types::{ConnectorError, ConnectorErrorKind};
use novarocks_failure_types::connector_reason::ICEBERG_TOO_MANY_OPEN_PARTITIONS;
use novarocks_failure_types::{
    FailureClass, FailureFact, FailureProjection, ResourceDimension, ResourceFacts, ResourceScope,
};
use std::{collections::HashMap, sync::Arc};

// Trino's default idle-writer check interval and minimum size, measured here
// against the bytes this driver has passed to FileIO.
const IDLE_CHECK_INTERVAL_BYTES: u64 = 256 << 20;
const IDLE_MIN_FILE_BYTES: u64 = 16 << 20;
// Trino's default writer sort buffer. All partitions of one driver share it,
// because this writer has no temporary files to spill a full buffer to.
const SORT_BUFFER_BYTES: u64 = 64 << 20;

type DataWriter = <IcebergDataFileWriterBuilder as IcebergWriterBuilder>::R;
type CloseFuture = futures::future::BoxFuture<'static, crate::iceberg::Result<Vec<DataFile>>>;
type Partition = Option<Struct>;

struct CurrentFileProgress {
    path: String,
    progress: StagedWriteProgress,
}

struct PartitionWriter {
    writer: Option<DataWriter>,
    close: Option<CloseFuture>,
    returned: Option<crate::iceberg::Result<Vec<DataFile>>>,
    current_file: Option<CurrentFileProgress>,
    buffered_bytes: u64,
    touched_since_check: bool,
    sort_tail: Option<SortTail>,
}

impl PartitionWriter {
    fn observe_append(&mut self, journal: &StagedPathJournal) -> Result<()> {
        let writer = self
            .writer
            .as_ref()
            .context("streaming Iceberg partition writer is closed")?;
        // The SDK's current-status methods require an open physical file.
        // This is called only after a successful nonempty SDK write.
        let path = writer.current_file_path();
        if self
            .current_file
            .as_ref()
            .is_none_or(|file| file.path != path)
        {
            let progress = journal
                .write_progress(&path)
                .context("streaming Iceberg file has no staged path write count")?;
            self.current_file = Some(CurrentFileProgress { path, progress });
        }
        let current_file = self.current_file.as_ref().unwrap();
        self.buffered_bytes = (writer.current_written_size() as u64)
            .saturating_sub(current_file.progress.accepted_bytes());
        self.touched_since_check = true;
        Ok(())
    }

    fn accepted_file_bytes(&self) -> u64 {
        self.current_file
            .as_ref()
            .map_or(0, |file| file.progress.accepted_bytes())
    }
}

#[derive(Debug)]
struct TooManyOpenPartitions {
    limit: u32,
    opening: u64,
}

impl std::fmt::Display for TooManyOpenPartitions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "Exceeded limit of {} open writers for partitions: {}",
            self.limit, self.opening
        )
    }
}

impl std::error::Error for TooManyOpenPartitions {}

impl FailureProjection for TooManyOpenPartitions {
    fn failure_fact(&self) -> FailureFact {
        FailureFact::new(FailureClass::Resource, ICEBERG_TOO_MANY_OPEN_PARTITIONS).with_resource(
            ResourceFacts {
                request_scope: Some(ResourceScope::Request),
                constraint_scope: Some(ResourceScope::Operator),
                dimension: ResourceDimension::Items,
                requested: Some(self.opening),
                required_growth: Some(1),
                limit: Some(u64::from(self.limit)),
                live: Some(self.opening - 1),
                committed: None,
            },
        )
    }
}

/// The whole source remains in the original BE writer while append/finish is
/// borrowed. Input pages are written immediately unless the files are sorted.
/// Sorted partitions hold pages up to a shared buffer size.
pub(crate) struct StreamingStagedDataFileWriter {
    context: StagedWriteContext,
    builder: IcebergDataFileWriterBuilder,
    splitter: Option<PartitionRows>,
    writers: HashMap<Partition, PartitionWriter>,
    completed: Vec<StagedDataFile>,
    journal: StagedPathJournal,
    write_batch_rows: usize,
    written_since_idle_check: u64,
    pending_idle_closes: Vec<Partition>,
    finishing: bool,
    file_sort: Option<FileSort>,
    sort_buffers: HashMap<Partition, (Option<PartitionKey>, SortBuffer)>,
    sort_buffered_bytes: u64,
    sort_buffer_limit: u64,
}
impl StreamingStagedDataFileWriter {
    pub(crate) fn new(context: StagedWriteContext, journal: &StagedPathJournal) -> Result<Self> {
        let builder = context
            .data_file_writer_builder(Some(journal))
            .map_err(anyhow::Error::msg)?;
        let splitter = if context.partition_spec().fields().is_empty() {
            None
        } else {
            Some(
                PartitionRows::new(context.schema().clone(), context.partition_spec().clone())
                    .context("build streaming Iceberg partition splitter")?,
            )
        };
        let write_batch_rows =
            row_group_write_batch_rows(context.max_row_group_bytes().map_err(anyhow::Error::msg)?);
        Ok(Self {
            context,
            builder,
            splitter,
            writers: HashMap::new(),
            completed: Vec::new(),
            journal: journal.clone(),
            write_batch_rows,
            written_since_idle_check: 0,
            pending_idle_closes: Vec::new(),
            finishing: false,
            file_sort: None,
            sort_buffers: HashMap::new(),
            sort_buffered_bytes: 0,
            sort_buffer_limit: SORT_BUFFER_BYTES,
        })
    }

    pub(crate) fn with_execution_resources(
        mut self,
        field_ids: &[i32],
        resources: ConnectorExecutionResources,
    ) -> Result<Self, ConnectorError> {
        self.context.resources = Some(resources.clone());
        if let Some(splitter) = &mut self.splitter {
            splitter.install_resources(resources.clone());
        }
        if !field_ids.is_empty() {
            self.file_sort = Some(FileSort::try_new(
                self.context.schema(),
                field_ids,
                resources,
            )?);
        } else if !self.context.layout.keys.is_empty() {
            self.file_sort = Some(FileSort::from_layout(
                self.context.schema(),
                &self.context.layout.keys,
                resources,
            )?);
        }
        Ok(self)
    }

    pub(crate) async fn append(&mut self, batch: RecordBatch) -> Result<()> {
        ensure!(
            !self.finishing,
            "streaming Iceberg writer is already finishing"
        );
        self.finish_idle_closes().await?;
        if batch.num_rows() == 0 {
            return Ok(());
        }
        let before = self.journal.total_accepted_bytes();
        let annotated = self
            .context
            .adapt(&batch)
            .map_err(super::WriteAdaptationError::into_connector_error)?;
        if let Some(splitter) = &self.splitter {
            let partitioned = splitter
                .split(&annotated)
                .context("split streaming Iceberg batch")?;
            for (partition, batch) in partitioned {
                self.accept(Some(partition), batch).await?;
            }
        } else {
            self.accept(None, annotated).await?;
        }
        let written = self.journal.total_accepted_bytes().wrapping_sub(before);
        self.consider_idle_close(written, IDLE_CHECK_INTERVAL_BYTES, IDLE_MIN_FILE_BYTES);
        self.finish_idle_closes().await
    }

    fn consider_idle_close(&mut self, written: u64, interval: u64, min_file_bytes: u64) {
        self.written_since_idle_check = self.written_since_idle_check.saturating_add(written);
        if self.written_since_idle_check <= interval {
            return;
        }
        for (key, slot) in &mut self.writers {
            if !slot.touched_since_check
                && !self.sort_buffers.contains_key(key)
                && slot.accepted_file_bytes() > min_file_bytes
            {
                self.pending_idle_closes.push(key.clone());
            }
            slot.touched_since_check = false;
        }
        self.written_since_idle_check = 0;
    }

    async fn finish_idle_closes(&mut self) -> Result<()> {
        while let Some(key) = self.pending_idle_closes.last().cloned() {
            self.close_partition(&key).await?;
            self.pending_idle_closes.pop();
        }
        Ok(())
    }

    async fn accept(&mut self, partition: Option<PartitionKey>, batch: RecordBatch) -> Result<()> {
        // This context has exactly one frozen partition spec. Use its actual
        // typed tuple, including NULLs, rather than a lossy path spelling.
        let key = partition.as_ref().map(|partition| partition.data().clone());
        self.admit_partition(&key)?;
        if self.file_sort.is_none() {
            let rows = batch.num_rows();
            return self
                .write_partition(key, partition, rows, move |offset, length| {
                    Ok(batch.slice(offset, length))
                })
                .await;
        }
        let (_, buffer) = self
            .sort_buffers
            .entry(key)
            .or_insert_with(|| (partition, SortBuffer::default()));
        self.sort_buffered_bytes += buffer.push(batch);
        while self.sort_buffered_bytes >= self.sort_buffer_limit {
            let largest = self
                .sort_buffers
                .iter()
                .max_by_key(|(_, (_, buffer))| buffer.bytes())
                .map(|(key, _)| key.clone())
                .context("Iceberg sort buffer lost its partition")?;
            self.flush_sorted(largest).await?;
        }
        Ok(())
    }

    /// A partition counts once, whether its rows are buffered or in a file.
    fn admit_partition(&self, key: &Partition) -> Result<()> {
        if self.writers.contains_key(key) || self.sort_buffers.contains_key(key) {
            return Ok(());
        }
        let buffered = self
            .sort_buffers
            .keys()
            .filter(|key| !self.writers.contains_key(*key))
            .count();
        let open = (self.writers.len() + buffered) as u64;
        let limit = self.context.max_partitions_per_writer;
        if open >= u64::from(limit) {
            return Err(ConnectorError::from_domain(
                ConnectorErrorKind::ResourceExhausted,
                TooManyOpenPartitions {
                    limit,
                    opening: open + 1,
                },
            )
            .with_public_failure_detail()
            .into());
        }
        Ok(())
    }

    async fn flush_sorted(&mut self, key: Partition) -> Result<()> {
        let (partition, buffer) = self
            .sort_buffers
            .remove(&key)
            .context("missing Iceberg sort buffer")?;
        self.sort_buffered_bytes -= buffer.bytes();
        let sort = self
            .file_sort
            .as_ref()
            .context("missing Iceberg file sort")?;
        let run = sort.sort(buffer)?;
        let tail = sort.tail(&run)?;
        let breaks_run = match self
            .writers
            .get(&key)
            .and_then(|slot| slot.sort_tail.as_ref())
        {
            Some(previous) => sort.begins_before(&run, previous)?,
            None => false,
        };
        // A rolling writer can cut a sorted run into multiple files.
        // Every file inherits the order of its contiguous input slice.
        if breaks_run {
            self.close_partition(&key).await?;
        }
        let rows = run.num_rows();
        self.write_partition(key.clone(), partition, rows, move |offset, length| {
            run.slice(offset, length)
        })
        .await?;
        self.writers
            .get_mut(&key)
            .context("missing Iceberg partition writer")?
            .sort_tail = Some(tail);
        Ok(())
    }

    async fn write_partition(
        &mut self,
        key: Partition,
        partition: Option<PartitionKey>,
        rows: usize,
        slice: impl Fn(usize, usize) -> Result<RecordBatch, ConnectorError>,
    ) -> Result<()> {
        let slot = match self.writers.entry(key) {
            std::collections::hash_map::Entry::Occupied(entry) => entry.into_mut(),
            std::collections::hash_map::Entry::Vacant(entry) => entry.insert(PartitionWriter {
                writer: Some(
                    self.builder
                        .build(partition)
                        .await
                        .context("open streaming Iceberg partition writer")?,
                ),
                close: None,
                returned: None,
                current_file: None,
                buffered_bytes: 0,
                touched_since_check: false,
                sort_tail: None,
            }),
        };
        let writer = slot
            .writer
            .as_mut()
            .context("streaming Iceberg partition writer is closed")?;
        for offset in (0..rows).step_by(self.write_batch_rows.min(rows)) {
            let length = (rows - offset).min(self.write_batch_rows);
            let page = slice(offset, length)?;
            writer
                .write(page)
                .await
                .context("write streaming Iceberg partition page")?;
        }
        slot.observe_append(&self.journal)
    }

    pub(crate) fn buffered_bytes(&self) -> u64 {
        self.writers
            .values()
            .fold(self.sort_buffered_bytes, |bytes, slot| {
                bytes.saturating_add(slot.buffered_bytes)
            })
    }

    async fn close_partition(&mut self, key: &Partition) -> Result<()> {
        let slot = self
            .writers
            .get_mut(key)
            .context("missing Iceberg partition writer")?;
        if slot.returned.is_none() {
            if slot.close.is_none() {
                let mut writer = slot
                    .writer
                    .take()
                    .context("streaming Iceberg partition close lost its original writer")?;
                slot.close = Some(Box::pin(async move { writer.close().await }));
            }
            // A cancelled borrower leaves this exact close future installed
            // in the same slot. Receive its files before dropping the future.
            slot.returned = Some(slot.close.as_mut().unwrap().as_mut().await);
            drop(slot.close.take());
        }
        slot.buffered_bytes = 0;
        if slot.returned.as_ref().unwrap().is_err() {
            return Err(slot.returned.take().unwrap().unwrap_err())
                .context("close streaming Iceberg partition writer");
        }
        let files = slot.returned.as_mut().unwrap().as_mut().unwrap();
        while let Some(file) = files.pop() {
            self.completed.push(StagedDataFile {
                data_file: retag_data_file_partition_spec_id(
                    file,
                    self.context.partition_spec_id(),
                )
                .map_err(anyhow::Error::msg)?,
                metadata: Arc::clone(&self.context.metadata),
                partition_spec_id: self.context.partition_spec_id(),
            });
        }
        self.writers.remove(key);
        Ok(())
    }

    pub(crate) async fn finish(&mut self) -> Result<Vec<StagedDataFile>> {
        self.finishing = true;
        self.finish_idle_closes().await?;
        while let Some(key) = self.sort_buffers.keys().next().cloned() {
            self.flush_sorted(key).await?;
        }
        while !self.writers.is_empty() {
            let key = self.writers.keys().next().unwrap().clone();
            self.close_partition(&key).await?;
        }
        Ok(std::mem::take(&mut self.completed))
    }

    /// Destroy live SDK handles first, so managed stream Drop can deposit its
    /// original abort F in the same journal before the actor polls cleanup.
    pub(crate) fn close_for_abort(&mut self) {
        self.finishing = true;
        self.sort_buffers.clear();
        self.sort_buffered_bytes = 0;
        for slot in self.writers.values_mut() {
            drop((slot.writer.take(), slot.close.take()));
            slot.buffered_bytes = 0;
            drop(slot.sort_tail.take());
        }
    }
    /// Only the original cleanup's positive close/deletion permits retirement
    /// of completed file facts. A failed cleanup keeps this same inventory.
    pub(crate) fn complete_abort(&mut self) {
        self.writers.clear();
        self.completed.clear();
        self.pending_idle_closes.clear();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::commit::data_writer::{
        PARQUET_ROW_GROUP_SIZE_BYTES_PROPERTY,
        tests::{build_local_fs_test_table, local_test_binding, test_batch},
    };

    fn tracked_context(
        table: &crate::iceberg::table::Table,
        journal: &StagedPathJournal,
        row_group_bytes: Option<u64>,
    ) -> StagedWriteContext {
        let mut context = StagedWriteContext::from_table(table).unwrap();
        context.file_io = crate::fs_io::build_task_writer_file_io(
            local_test_binding(),
            Some(journal.clone()),
            None,
        );
        if let Some(row_group_bytes) = row_group_bytes {
            let properties = HashMap::from([(
                PARQUET_ROW_GROUP_SIZE_BYTES_PROPERTY.to_owned(),
                row_group_bytes.to_string(),
            )]);
            context.metadata = Arc::new(
                context
                    .metadata()
                    .clone()
                    .into_builder(None)
                    .set_properties(properties)
                    .unwrap()
                    .build()
                    .unwrap()
                    .metadata,
            );
        }
        context
    }

    #[tokio::test]
    async fn rolling_at_one_byte_writes_one_file_per_page_and_counts_accepted_bytes() {
        let table = build_local_fs_test_table("stream_target_size", false).await;
        let journal = StagedPathJournal::default();
        let context = tracked_context(&table, &journal, None)
            .with_frozen_file_shaping(1, 100)
            .unwrap();
        let io = context.file_io().clone();
        let mut writer = StreamingStagedDataFileWriter::new(context, &journal).unwrap();
        for value in [4, 7, 8] {
            writer.append(test_batch(&[value])).await.unwrap();
        }
        let files = writer.finish().await.unwrap();
        assert_eq!(files.len(), 3);
        for file in files {
            assert_eq!(file.data_file.record_count(), 1);
            let path = file.data_file.file_path();
            let stored = io.new_input(path).unwrap().metadata().await.unwrap().size;
            assert_eq!(file.data_file.file_size_in_bytes(), stored);
            assert_eq!(
                journal.write_progress(path).unwrap().accepted_bytes(),
                stored
            );
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn independent_managed_writers_roll_identical_contents_into_distinct_keys() {
        use crate::commit::write_stack::domain::{IcebergCreationScope, IcebergWriteSessionId};
        use crate::delete_file::IcebergFileFormat;
        use novarocks_connector_api::connector::ConnectorRequestContext;
        use novarocks_connector_api::connector::write_stack::ConnectorWriterPhysicalContext;
        use novarocks_resource_api::stop::StopSource;
        use sha2::{Digest, Sha256};

        let table = build_local_fs_test_table("managed_roll", false).await;
        let scope =
            IcebergCreationScope::try_new(IcebergWriteSessionId::new(), [1; 16], [2; 32]).unwrap();
        let physical = ConnectorWriterPhysicalContext::new([3; 16], 1, [4; 16], 0, 0);
        let stop = StopSource::new();
        let request = ConnectorRequestContext::try_new(
            std::time::Instant::now() + std::time::Duration::from_secs(60),
            stop.view(),
            novarocks_connector_types::testkit::statement_operation_identity(),
        )
        .unwrap();
        let mut path_receipts = Vec::new();
        for _ in 0..2 {
            let journal = StagedPathJournal::managed();
            let mut context = StagedWriteContext::from_table(&table)
                .unwrap()
                .with_frozen_file_shaping(1, 100)
                .unwrap();
            context.file_io = crate::fs_io::build_managed_file_io(
                table.metadata().location(),
                local_test_binding().for_request(request.clone()),
                scope,
                physical,
                IcebergFileFormat::Parquet,
                journal.clone(),
                None,
            )
            .unwrap();
            let io = context.file_io().clone();
            let mut writer = StreamingStagedDataFileWriter::new(context, &journal).unwrap();
            for row in [1, 2] {
                writer.append(test_batch(&[row])).await.unwrap();
            }
            let files = writer.finish().await.unwrap();
            assert_eq!(files.len(), 2);
            for file in files {
                let path = file.data_file.file_path();
                let bytes = io.new_input(path).unwrap().read().await.unwrap();
                let receipt = journal.receipt(path).unwrap().unwrap();
                assert_eq!(receipt.size(), bytes.len() as u64);
                assert_eq!(
                    receipt.content_sha256(),
                    <[u8; 32]>::from(Sha256::digest(&bytes))
                );
                assert_eq!(
                    receipt.identity(),
                    scope
                        .identity(physical, path, IcebergFileFormat::Parquet)
                        .unwrap()
                );
                path_receipts.push((path.to_owned(), receipt));
            }
        }
        assert_eq!(
            path_receipts
                .iter()
                .map(|(path, _)| path)
                .collect::<std::collections::BTreeSet<_>>()
                .len(),
            4
        );
        let digests = |files: &[(
            String,
            crate::commit::write_stack::domain::IcebergCreationReceipt,
        )]| {
            files
                .iter()
                .map(|(_, receipt)| receipt.content_sha256())
                .collect::<std::collections::BTreeSet<_>>()
        };
        assert_eq!(digests(&path_receipts[..2]), digests(&path_receipts[2..]));
    }

    #[tokio::test]
    async fn idle_check_closes_only_an_untouched_file_above_minimum_and_can_reopen_it() {
        let table = build_local_fs_test_table("stream_idle", true).await;
        let journal = StagedPathJournal::default();
        let context = tracked_context(&table, &journal, Some(1));
        let mut writer = StreamingStagedDataFileWriter::new(context, &journal).unwrap();
        // A flushed row group can still be in Parquet's buffered output.
        // Each burst contains enough one-row groups to reach FileIO.
        const ROWS_PER_BURST: usize = 1024;
        let mut initial = vec![1; ROWS_PER_BURST];
        initial.resize(2 * ROWS_PER_BURST, 2);
        let active = test_batch(&[2; ROWS_PER_BURST]);
        writer.append(test_batch(&initial)).await.unwrap();
        let written = writer.written_since_idle_check;
        assert!(written > 0);

        // Drive the same idle selection with a small interval and minimum.
        // An equal interval does not trigger the first check.
        writer.consider_idle_close(0, written, 0);
        assert!(writer.writers.values().all(|slot| slot.touched_since_check));
        writer.consider_idle_close(0, written - 1, 0);
        assert!(
            writer
                .writers
                .values()
                .all(|slot| !slot.touched_since_check)
        );
        assert!(writer.pending_idle_closes.is_empty());

        writer.append(active.clone()).await.unwrap();
        let idle = writer
            .writers
            .values()
            .find(|slot| !slot.touched_since_check)
            .unwrap();
        let idle_bytes = idle.accepted_file_bytes();
        assert!(idle_bytes > 0);
        writer.consider_idle_close(0, 0, idle_bytes);
        assert!(writer.pending_idle_closes.is_empty());

        writer.append(active).await.unwrap();
        writer.consider_idle_close(0, 0, idle_bytes - 1);
        assert_eq!(writer.pending_idle_closes.len(), 1);
        writer.finish_idle_closes().await.unwrap();
        assert_eq!(writer.writers.len(), 1);
        assert_eq!(writer.completed.len(), 1);
        let idle_file = &writer.completed[0].data_file;
        assert_eq!(idle_file.record_count(), ROWS_PER_BURST as u64);
        assert_eq!(
            journal
                .write_progress(idle_file.file_path())
                .unwrap()
                .accepted_bytes(),
            idle_file.file_size_in_bytes()
        );

        writer.append(test_batch(&[1])).await.unwrap();
        assert_eq!(writer.writers.len(), 2);
        let mut rows = writer
            .finish()
            .await
            .unwrap()
            .into_iter()
            .map(|file| file.data_file.record_count())
            .collect::<Vec<_>>();
        rows.sort_unstable();
        assert_eq!(rows, [1, ROWS_PER_BURST as u64, 3 * ROWS_PER_BURST as u64]);
        assert_eq!(writer.buffered_bytes(), 0);
    }

    #[tokio::test]
    async fn row_group_flush_releases_buffered_bytes_and_idle_check_counts_actual_writes() {
        let table = build_local_fs_test_table("stream_buffered_size", false).await;
        let journal = StagedPathJournal::default();
        let context = tracked_context(&table, &journal, Some(512));
        let mut writer = StreamingStagedDataFileWriter::new(context, &journal).unwrap();
        writer.append(test_batch(&[0])).await.unwrap();
        assert_eq!(writer.written_since_idle_check, 0);
        assert_eq!(journal.total_accepted_bytes(), 0);
        assert!(writer.buffered_bytes() > 0);
        let mut buffered = writer.buffered_bytes();
        // Span multiple row groups so a flush also drains the SDK's
        // buffered output into the original FileIO writer.
        for value in 1..4096 {
            writer.append(test_batch(&[value])).await.unwrap();
            let slot = writer.writers.values().next().unwrap();
            let written = slot.accepted_file_bytes();
            let sdk_bytes = slot.writer.as_ref().unwrap().current_written_size() as u64;
            assert_eq!(writer.buffered_bytes(), sdk_bytes - written);
            if written > 0 {
                assert!(writer.buffered_bytes() < buffered);
                assert_eq!(writer.written_since_idle_check, written);
                break;
            }
            buffered = writer.buffered_bytes();
        }
        assert!(
            journal.total_accepted_bytes() > 0,
            "a row group has flushed"
        );
        let files = writer.finish().await.unwrap();
        assert_eq!(files.len(), 1);
        assert!(
            files[0]
                .data_file
                .split_offsets()
                .is_some_and(|groups| groups.len() > 1)
        );
        assert_eq!(writer.buffered_bytes(), 0);
    }

    #[tokio::test]
    async fn three_input_pages_use_one_real_unpartitioned_file() {
        let table = build_local_fs_test_table("stream_three_pages", false).await;
        let journal = StagedPathJournal::default();
        let context = tracked_context(&table, &journal, None);
        let io = context.file_io().clone();
        let mut writer = StreamingStagedDataFileWriter::new(context, &journal).unwrap();
        for ids in [&[1][..], &[2][..], &[3][..]] {
            writer.append(test_batch(ids)).await.unwrap();
        }
        assert_eq!(
            journal.snapshot().len(),
            1,
            "all pages retain the same original object path"
        );
        let files = writer.finish().await.unwrap();
        assert_eq!(files.len(), 1);
        assert_eq!(files[0].data_file.record_count(), 3);
        assert!(io.exists(files[0].data_file.file_path()).await.unwrap());
    }

    #[test]
    fn object_layout_uses_url_safe_little_endian_hash_and_table_context() {
        use crate::commit::data_writer::ObjectLayout;
        let table = "s3://lake/ns/t";
        assert_eq!(
            ObjectLayout::new(table, "s3://lake/ns/t/data", false).location(None, "foo"),
            "s3://lake/ns/t/data/IMSl9g/foo"
        );
        assert_eq!(
            ObjectLayout::new(table, "s3://objects/files", false).location(None, "foo"),
            "s3://objects/files/IMSl9g/ns/t/foo"
        );
    }

    #[tokio::test]
    async fn ordinary_layout_sorts_across_row_groups_and_writes_bloom_and_codec() {
        use crate::commit::file_layout::{FileLayout, FileSortKey};
        use arrow::array::Int32Array;
        use parquet::{
            arrow::arrow_reader::ParquetRecordBatchReaderBuilder,
            basic::Compression,
            file::{
                properties::ReaderProperties,
                reader::{FileReader, SerializedFileReader},
                serialized_reader::ReadOptionsBuilder,
            },
        };
        let table = build_local_fs_test_table("stream_ordinary_layout", false).await;
        let journal = StagedPathJournal::default();
        let layout = FileLayout {
            keys: vec![FileSortKey {
                field_id: 1,
                path: vec![0],
                descending: true,
                nulls_first: false,
            }],
            bloom_columns: vec!["id".into()],
            object_store: true,
            ..Default::default()
        };
        let mut context = tracked_context(&table, &journal, Some(1))
            .with_file_layout(Compression::SNAPPY, Arc::new(layout));
        // Supply the resolved root just as the distributed writer does.
        let root = format!(
            "{}/data",
            context.metadata().location().trim_end_matches('/')
        );
        context.metadata = Arc::new(
            context
                .metadata()
                .clone()
                .into_builder(None)
                .set_properties(HashMap::from([("write.data.path".to_owned(), root)]))
                .unwrap()
                .build()
                .unwrap()
                .metadata,
        );
        let io = context.file_io().clone();
        let mut writer = StreamingStagedDataFileWriter::new(context, &journal)
            .unwrap()
            .with_execution_resources(
                &[],
                crate::commit::write_stack::test_support::writer_resources(),
            )
            .unwrap();
        for page in [[5, 6], [3, 4], [2, 7]] {
            writer.append(test_batch(&page)).await.unwrap();
        }
        let mut contents = Vec::new();
        for file in writer.finish().await.unwrap() {
            let path = file.data_file.file_path();
            assert_eq!(path.rsplit('/').nth(1).unwrap().len(), 6);
            let bytes = io.new_input(path).unwrap().read().await.unwrap();
            let reader = SerializedFileReader::new_with_options(
                bytes.clone(),
                ReadOptionsBuilder::new()
                    .with_reader_properties(
                        ReaderProperties::builder()
                            .set_read_bloom_filter(true)
                            .build(),
                    )
                    .build(),
            )
            .unwrap();
            assert!(reader.num_row_groups() > 1);
            let mut values = Vec::new();
            for i in 0..reader.num_row_groups() {
                let group = reader.get_row_group(i).unwrap();
                assert_eq!(
                    group.metadata().column(0).compression(),
                    Compression::SNAPPY
                );
                let filter = group
                    .get_column_bloom_filter(0)
                    .expect("id has a bloom filter");
                for batch in ParquetRecordBatchReaderBuilder::try_new(bytes.clone())
                    .unwrap()
                    .with_row_groups(vec![i])
                    .build()
                    .unwrap()
                {
                    let batch = batch.unwrap();
                    let ids = batch
                        .column(0)
                        .as_any()
                        .downcast_ref::<Int32Array>()
                        .unwrap();
                    for id in ids.values() {
                        assert!(filter.check(id));
                        values.push(*id);
                    }
                }
            }
            contents.push(values);
        }
        contents.sort();
        assert_eq!(contents, [vec![7, 6, 5, 4, 3, 2]]);
    }

    #[tokio::test]
    async fn stored_bloom_settings_skip_columns_that_cannot_have_a_filter() {
        use crate::commit::file_layout::FileLayout;
        use crate::iceberg::spec::{
            FormatVersion, NestedField, PartitionSpec, PrimitiveType, Schema, SortOrder,
            TableMetadataBuilder, Type,
        };
        use arrow::array::{BooleanArray, Int32Array};
        use parquet::file::{
            properties::ReaderProperties,
            reader::{FileReader, SerializedFileReader},
            serialized_reader::ReadOptionsBuilder,
        };
        let table = build_local_fs_test_table("stream_stored_bloom", false).await;
        let journal = StagedPathJournal::default();
        let mut context = tracked_context(&table, &journal, None);
        let schema = Schema::builder()
            .with_fields(vec![
                NestedField::required(1, "id", Type::Primitive(PrimitiveType::Int)).into(),
                NestedField::optional(2, "flag", Type::Primitive(PrimitiveType::Boolean)).into(),
                NestedField::optional(3, "amount", Type::Primitive(PrimitiveType::Int)).into(),
            ])
            .build()
            .unwrap();
        let properties = [
            ("id", "TRUE"),
            ("flag", "true"),
            ("amount", "abc"),
            ("missing", "true"),
        ]
        .map(|(column, value)| {
            (
                format!("{}{column}", crate::table_properties::layout::BLOOM),
                value.to_owned(),
            )
        });
        let metadata = TableMetadataBuilder::new(
            schema,
            PartitionSpec::unpartition_spec(),
            SortOrder::unsorted_order(),
            table.metadata().location().to_owned(),
            FormatVersion::V2,
            HashMap::from(properties),
        )
        .unwrap()
        .build()
        .unwrap()
        .metadata;
        let schema = metadata.current_schema().clone();
        let arrow = Arc::new(crate::iceberg::arrow::schema_to_arrow_schema(&schema).unwrap());
        context.writer_schema = schema;
        context.annotated_schema = arrow.clone();
        context.layout = Arc::new(FileLayout::bind(&metadata, true, None).unwrap());
        let io = context.file_io().clone();
        let mut writer = StreamingStagedDataFileWriter::new(context, &journal).unwrap();
        writer
            .append(
                RecordBatch::try_new(
                    arrow,
                    vec![
                        Arc::new(Int32Array::from(vec![1, 2])),
                        Arc::new(BooleanArray::from(vec![Some(true), None])),
                        Arc::new(Int32Array::from(vec![Some(3), None])),
                    ],
                )
                .unwrap(),
            )
            .await
            .unwrap();
        let files = writer.finish().await.unwrap();
        let bytes = io
            .new_input(files[0].data_file.file_path())
            .unwrap()
            .read()
            .await
            .unwrap();
        let reader = SerializedFileReader::new_with_options(
            bytes,
            ReadOptionsBuilder::new()
                .with_reader_properties(
                    ReaderProperties::builder()
                        .set_read_bloom_filter(true)
                        .build(),
                )
                .build(),
        )
        .unwrap();
        let group = reader.get_row_group(0).unwrap();
        let filters = [0, 1, 2].map(|column| group.get_column_bloom_filter(column).is_some());
        assert_eq!(filters, [true, false, false]);
    }

    #[tokio::test]
    async fn nested_sort_observes_parent_nulls_and_moves_whole_rows_in_parquet() {
        use crate::commit::file_layout::{FileLayout, FileSortKey};
        use crate::iceberg::spec::{NestedField, PrimitiveType, Schema, StructType, Type};
        use arrow::array::{Array, Int32Array, StructArray};
        use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
        let table = build_local_fs_test_table("stream_nested_layout", false).await;
        let journal = StagedPathJournal::default();
        let mut context = tracked_context(&table, &journal, None);
        let schema = Schema::builder()
            .with_fields(vec![
                NestedField::required(1, "id", Type::Primitive(PrimitiveType::Int)).into(),
                NestedField::optional(
                    2,
                    "row_t",
                    Type::Struct(StructType::new(vec![
                        NestedField::optional(3, "other", Type::Primitive(PrimitiveType::Int))
                            .into(),
                        NestedField::optional(4, "name", Type::Primitive(PrimitiveType::Int))
                            .into(),
                    ])),
                )
                .into(),
            ])
            .build()
            .unwrap();
        let arrow = Arc::new(crate::iceberg::arrow::schema_to_arrow_schema(&schema).unwrap());
        context.writer_schema = Arc::new(schema);
        context.annotated_schema = arrow.clone();
        context.layout = Arc::new(FileLayout {
            keys: vec![FileSortKey {
                field_id: 4,
                path: vec![1, 1],
                descending: false,
                nulls_first: true,
            }],
            ..Default::default()
        });
        let io = context.file_io().clone();
        let mut writer = StreamingStagedDataFileWriter::new(context, &journal)
            .unwrap()
            .with_execution_resources(
                &[],
                crate::commit::write_stack::test_support::writer_resources(),
            )
            .unwrap();
        let arrow::datatypes::DataType::Struct(fields) = arrow.field(1).data_type() else {
            panic!()
        };
        let rows = StructArray::new(
            fields.clone(),
            vec![
                Arc::new(Int32Array::from(vec![1, 9, 5, 4])),
                Arc::new(Int32Array::from(vec![Some(9), Some(1), Some(7), None])),
            ],
            Some(arrow::buffer::NullBuffer::from(vec![
                true, true, false, true,
            ])),
        );
        writer
            .append(
                RecordBatch::try_new(
                    arrow,
                    vec![
                        Arc::new(Int32Array::from(vec![10, 20, 30, 40])),
                        Arc::new(rows),
                    ],
                )
                .unwrap(),
            )
            .await
            .unwrap();
        let files = writer.finish().await.unwrap();
        assert_eq!(files.len(), 1);
        let bytes = io
            .new_input(files[0].data_file.file_path())
            .unwrap()
            .read()
            .await
            .unwrap();
        let mut reader = ParquetRecordBatchReaderBuilder::try_new(bytes)
            .unwrap()
            .build()
            .unwrap();
        let batch = reader.next().unwrap().unwrap();
        let ids = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        assert!(matches!(
            &ids.values()[..],
            [30, 40, 20, 10] | [40, 30, 20, 10]
        ));
        let row = batch
            .column(1)
            .as_any()
            .downcast_ref::<StructArray>()
            .unwrap();
        assert_eq!(row.null_count(), 1);
        assert_eq!(
            &row.column(0)
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap()
                .values()[2..],
            &[9, 1]
        );
        assert_eq!(
            &row.column(1)
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap()
                .values()[2..],
            &[1, 9]
        );
    }

    /// Write pages in arrival order and return the rows of each file.
    async fn sorted_files(name: &str, limit: Option<u64>, pages: &[&[i32]]) -> Vec<Vec<i32>> {
        use arrow::array::Int32Array;
        use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

        let table = build_local_fs_test_table(name, false).await;
        let journal = StagedPathJournal::default();
        let context = tracked_context(&table, &journal, None);
        let io = context.file_io().clone();
        let mut writer = StreamingStagedDataFileWriter::new(context, &journal)
            .unwrap()
            .with_execution_resources(
                &[1],
                crate::commit::write_stack::test_support::writer_resources(),
            )
            .unwrap();
        if let Some(limit) = limit {
            writer.sort_buffer_limit = limit;
        }
        for ids in pages {
            writer.append(test_batch(ids)).await.unwrap();
        }

        let files = writer.finish().await.unwrap();
        let mut contents = Vec::new();
        for file in files {
            let bytes = io
                .new_input(file.data_file.file_path())
                .unwrap()
                .read()
                .await
                .unwrap();
            let reader = ParquetRecordBatchReaderBuilder::try_new(bytes)
                .unwrap()
                .build()
                .unwrap();
            let mut values = Vec::new();
            for batch in reader {
                let batch = batch.unwrap();
                let ids = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .unwrap();
                values.extend_from_slice(ids.values());
            }
            contents.push(values);
        }
        contents.sort();
        contents
    }

    #[tokio::test]
    async fn sorted_pages_share_one_file_in_any_arrival_order() {
        let pages: [&[i32]; 3] = [&[6, 2], &[5, 4], &[3, 1]];
        let files = sorted_files("stream_sorted_state_pages", None, &pages).await;
        assert_eq!(files, [vec![1, 2, 3, 4, 5, 6]]);
    }

    #[tokio::test]
    async fn a_full_sort_buffer_opens_a_new_file_only_at_a_key_inversion() {
        let pages: [&[i32]; 3] = [&[3, 1], &[5, 4], &[6, 2]];
        let files = sorted_files("stream_sorted_state_runs", Some(1), &pages).await;
        assert_eq!(files, [vec![1, 3, 4, 5], vec![2, 6]]);
    }

    #[tokio::test]
    async fn sorted_partitions_share_the_buffer_and_the_partition_limit() {
        let table = build_local_fs_test_table("stream_sorted_partitions", true).await;
        let journal = StagedPathJournal::default();
        let mut context = tracked_context(&table, &journal, None);
        context.max_partitions_per_writer = 2;
        let mut writer = StreamingStagedDataFileWriter::new(context, &journal)
            .unwrap()
            .with_execution_resources(
                &[1],
                crate::commit::write_stack::test_support::writer_resources(),
            )
            .unwrap();
        writer.append(test_batch(&[0, 1])).await.unwrap();
        assert!(writer.writers.is_empty());
        assert!(writer.buffered_bytes() > 0);
        // One partition has an open file and buffered rows. It counts once.
        writer
            .flush_sorted(writer.sort_buffers.keys().next().unwrap().clone())
            .await
            .unwrap();
        writer.append(test_batch(&[1, 0])).await.unwrap();
        let error = writer.append(test_batch(&[2])).await.unwrap_err();
        assert!(
            error
                .to_string()
                .contains("limit of 2 open writers for partitions: 3")
        );
        let files = writer.finish().await.unwrap();
        assert_eq!(writer.buffered_bytes(), 0);
        assert_eq!(files.len(), 2);
        let rows: u64 = files.iter().map(|file| file.data_file.record_count()).sum();
        assert_eq!(rows, 4);
    }

    #[tokio::test]
    async fn interleaved_pages_keep_one_real_writer_per_partition() {
        let table = build_local_fs_test_table("stream_interleaved_partitions", true).await;
        let journal = StagedPathJournal::default();
        let context = tracked_context(&table, &journal, None);
        let io = context.file_io().clone();
        let mut writer = StreamingStagedDataFileWriter::new(context, &journal).unwrap();
        for ids in [&[0, 1][..], &[0][..], &[1, 0][..]] {
            writer.append(test_batch(ids)).await.unwrap();
        }
        let files = writer.finish().await.unwrap();
        assert_eq!(files.len(), 2);
        let mut counts = files
            .iter()
            .map(|file| file.data_file.record_count())
            .collect::<Vec<_>>();
        counts.sort_unstable();
        assert_eq!(counts, vec![2, 3]);
        for file in &files {
            assert!(io.exists(file.data_file.file_path()).await.unwrap());
        }
    }
    #[tokio::test]
    async fn dropping_a_close_waiter_keeps_the_original_sdk_close_until_resumed() {
        use futures::FutureExt;
        let table = build_local_fs_test_table("stream_close_custody", false).await;
        let journal = StagedPathJournal::default();
        let context = tracked_context(&table, &journal, None);
        let mut writer = StreamingStagedDataFileWriter::new(context, &journal).unwrap();
        writer.append(test_batch(&[1, 2, 3])).await.unwrap();
        let gate = Arc::new(tokio::sync::Notify::new());
        let slot = writer.writers.values_mut().next().unwrap();
        let mut original = slot.writer.take().unwrap();
        let waited = gate.clone();
        slot.close = Some(Box::pin(async move {
            waited.notified().await;
            original.close().await
        }));
        writer.pending_idle_closes.push(None);
        assert!(writer.append(test_batch(&[])).now_or_never().is_none());
        assert!(writer.writers.values().next().unwrap().close.is_some());
        assert_eq!(writer.pending_idle_closes, [None]);
        assert!(writer.writers.values().next().unwrap().returned.is_none());
        assert_eq!(journal.snapshot().len(), 1);
        gate.notify_one();
        let files = writer.finish().await.unwrap();
        assert_eq!(files.len(), 1);
        assert_eq!(files[0].data_file.record_count(), 3);
    }
    #[tokio::test]
    async fn empty_input_opens_no_object_and_cannot_be_appended_after_finish() {
        let table = build_local_fs_test_table("stream_empty", false).await;
        let journal = StagedPathJournal::default();
        let mut writer =
            StreamingStagedDataFileWriter::new(tracked_context(&table, &journal, None), &journal)
                .unwrap();
        writer.append(test_batch(&[])).await.unwrap();
        assert!(writer.finish().await.unwrap().is_empty());
        assert!(journal.snapshot().is_empty());
        assert!(writer.append(test_batch(&[1])).await.is_err());
    }
}
