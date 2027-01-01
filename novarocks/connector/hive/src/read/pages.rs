// SPDX-License-Identifier: Apache-2.0

//! Resolve against the original file. Decode each projected physical leaf
//! once, then restore logical order and repeated assignments.
use super::*;
use arrow_array::{ArrayRef, Int32Array};
use futures::{Stream, StreamExt, stream::BoxStream};
use novarocks_connector_api::connector::{ConnectorExecutionResources, ConnectorResourceClass};
use novarocks_fs::{
    FileCancellation, FileFormat, FileIdentity, FileProjection, FileRangeService, FileReadRange,
    FileReadRequest, FileReaderOptions, ParquetInterpretationPolicy, ParquetLeafBatch,
    ParquetLeafReader, ReaderSizing, read_parquet_footer_async,
};
use parquet::schema::types::SchemaDescriptor;
use std::{
    num::NonZeroUsize,
    pin::Pin,
    sync::Mutex,
    task::{Context, Poll},
};
use temporal::Zone;

pub(crate) struct Factory {
    pub(crate) zone: Zone,
    pub(crate) options: FileReaderOptions,
    pub(crate) storage: Arc<RoleStorage>,
    pub(crate) service: Arc<FileRangeService>,
}
struct Provider {
    zone: Zone,
    options: FileReaderOptions,
    storage: Arc<RoleStorage>,
    service: Arc<FileRangeService>,
    request: ConnectorRequestContext,
    resources: ConnectorExecutionResources,
}
impl TypedConnectorPageSourceProviderFactory<Runtime> for Factory {
    fn create_page_source_provider(
        &self,
        request: &ConnectorRequestContext,
        resources: ConnectorExecutionResources,
    ) -> Result<Arc<dyn TypedConnectorPageSourceProvider<Runtime>>, Error> {
        Ok(Arc::new(Provider {
            zone: self.zone,
            options: self.options,
            storage: self.storage.clone(),
            service: self.service.clone(),
            request: request.clone(),
            resources,
        }))
    }
}

struct Requested<'a> {
    columns: &'a [FieldRead],
    partition: Option<&'a partition::Selected>,
    by_name: bool,
    zone: Zone,
}

#[derive(Debug)]
struct Projection {
    leaves: Vec<usize>,
    output: Vec<Output>,
    zone: Zone,
}
#[derive(Debug)]
enum Output {
    File(nested::Node),
    Key(partition::Constant),
}
impl Projection {
    fn bind(schema: &SchemaDescriptor, requested: Requested<'_>) -> Result<Self, Error> {
        let roots = nested::Branch::roots(schema);
        let mut binding = nested::Binding {
            schema,
            leaves: BTreeSet::new(),
        };
        let mut output = Vec::with_capacity(requested.columns.len());
        for field in requested.columns {
            let target = match &field.ty {
                PhysicalType::Partition(key) => {
                    let raw = requested
                        .partition
                        .and_then(|p| p.values.get(&field.ordinal))
                        .ok_or_else(invalid)?;
                    output.push(Output::Key(key.prefill(raw)?));
                    continue;
                }
                PhysicalType::File(ty) => ty,
            };
            let root = if requested.by_name {
                nested::Branch::named(&roots, &field.name)
            } else {
                roots.get(field.ordinal)
            };
            let layout = target.layout()?;
            let node = match root {
                Some(root) => {
                    let source = requested
                        .partition
                        .and_then(|p| p.sources.get(&field.ordinal))
                        .unwrap_or(target);
                    let paths = field.paths.iter().map(Vec::as_slice).collect::<Vec<_>>();
                    binding.bind(root, source, target, &paths, &layout)?
                }
                None => nested::Node::Missing(layout),
            };
            output.push(Output::File(node));
        }
        let leaves = binding.leaves.into_iter().collect();
        Ok(Self {
            leaves,
            output,
            zone: requested.zone,
        })
    }
    fn page(
        &self,
        batch: &ParquetLeafBatch,
        resources: &ConnectorExecutionResources,
    ) -> Result<SourcePage, Error> {
        resources.checkpoint()?;
        let rows = batch.rows;
        let mut output: Vec<ArrayRef> = Vec::with_capacity(self.output.len().max(1));
        if self.output.is_empty() {
            output.push(Arc::new(Int32Array::from_value(1, rows)));
        }
        for slot in &self.output {
            resources.checkpoint()?;
            output.push(match slot {
                Output::Key(key) => key.repeat(rows)?,
                Output::File(node) => node.array(batch, &self.leaves, self.zone)?,
            });
        }
        let bytes = output
            .iter()
            .map(|a| a.get_array_memory_size() as u64)
            .sum();
        let owner = resources.try_reserve(ConnectorResourceClass::ReaderOutput, bytes)?;
        SourcePage::try_new_accounted(rows, output, owner.into_output(bytes)?)
    }
}

#[derive(Default)]
struct Progress {
    metrics: PageSourceMetrics,
    first: Option<FileReaderFirstBatch>,
    reader_bytes: u64,
}

// Keep metadata and the retained small-file input charged until this decoder
// closes. Output allocations instead travel with the published SourcePage.
struct Reader {
    inner: ParquetLeafReader,
    base_bytes: u64,
    small: bool,
    projection: Projection,
    sizing: ReaderSizing,
    memory: novarocks_connector_api::connector::ConnectorResourceReservation,
}

impl Reader {
    async fn open(
        file: novarocks_fs::BoundFile,
        range: FileReadRange,
        options: FileReaderOptions,
        context: novarocks_fs::FileReadContext,
        requested: Requested<'_>,
        resources: &ConnectorExecutionResources,
    ) -> Result<Self, Error> {
        resources.checkpoint()?;
        let size = file.identity().file_size();
        let small = (1..=novarocks_fs::SMALL_FILE_PROBE_MAX_BYTES).contains(&size);
        let reserve = |bytes| resources.try_reserve(ConnectorResourceClass::ReaderState, bytes);
        let retained = small.then(|| reserve(size)).transpose()?;
        // Trino 484 ParquetReaderOptions defaults.
        let sizing = ReaderSizing {
            max_read_rows: NonZeroUsize::new(8192).unwrap(),
            max_read_bytes: 16 * 1024 * 1024,
        };
        let footer = read_parquet_footer_async(FileReadRequest {
            file,
            format: FileFormat::Parquet(ParquetInterpretationPolicy::DerivedByteRepresentation {
                preserve_top_level_dictionary: false,
            }),
            range,
            projection: FileProjection::All,
            sizing,
            predicates: Arc::new([]),
            row_groups: None,
            options,
            prepared_input: None,
            context,
        })
        .await?;
        // Range readers retain no whole-file probe. The metadata is
        // their first allocation, followed by each selected row group.
        let metadata = footer.metadata().memory_size() as u64;
        let memory = match retained {
            Some(mut memory) => {
                memory.try_grow(metadata)?;
                memory
            }
            None => reserve(metadata)?,
        };
        let projection =
            Projection::bind(footer.metadata().file_metadata().schema_descr(), requested)?;
        let inner = footer.open_leaves(projection.leaves.clone())?;
        Ok(Self {
            base_bytes: memory.bytes(),
            small,
            inner,
            projection,
            sizing,
            memory,
        })
    }
    async fn next(
        &mut self,
        resources: &ConnectorExecutionResources,
        progress: &Mutex<Progress>,
    ) -> Result<Option<SourcePage>, Error> {
        resources.checkpoint()?;
        if !self.small {
            let wanted = self
                .base_bytes
                .saturating_add(self.inner.next_group_bytes());
            if wanted > self.memory.bytes() {
                self.memory.try_grow(wanted - self.memory.bytes())?
            } else if wanted < self.memory.bytes() {
                self.memory.shrink_to(wanted)?
            }
        }
        progress.lock().expect("Hive stream progress").reader_bytes = self.memory.bytes();
        let next = self.inner.next_batch().await;
        let metrics = self.inner.metrics_snapshot();
        let mut p = progress.lock().expect("Hive stream progress");
        p.metrics.completed_bytes = metrics.bytes_read;
        p.metrics.completed_positions = metrics.rows_decoded;
        p.metrics.file = metrics.into();
        let Some(batch) = next? else {
            return Ok(None);
        };
        if batch.rows != 0 {
            let reader_batch_rows = self.inner.reader_batch_rows();
            p.first.get_or_insert(FileReaderFirstBatch {
                max_read_rows: self.sizing.max_read_rows.get(),
                max_read_bytes: self.sizing.max_read_bytes,
                reader_batch_rows,
                decoded_rows: batch.rows,
            });
        }
        drop(p);
        self.projection.page(&batch, resources).map(Some)
    }
}
struct Pages {
    stream: BoxStream<'static, Result<SourcePage, Error>>,
    progress: Arc<Mutex<Progress>>,
    cancellation: FileCancellation,
}

impl TypedConnectorPageSourceProvider<Runtime> for Provider {
    fn create_page_stream(
        &self,
        _: &ConnectorSession,
        table: &Table,
        _: Option<&()>,
        split: &Split,
        _: u64,
        keys: &[Assignment<Key>],
        _: &Arc<dyn DynamicFilter<Key>>,
        turn: &ConnectorTurn,
    ) -> Result<OwnedConnectorPageStream, Error> {
        if !split.belongs_to(table) || table.keys().iter().ne(keys.iter().map(Assignment::column)) {
            return Err(invalid());
        }
        let split = split.clone();
        let columns = table.columns.clone();
        let by_name = table.by_name;
        let zone = self.zone;
        let resources = self.resources.clone();
        let request = self.request.clone();
        let options = self.options;
        let storage = self.storage.clone();
        let turn = turn.clone();
        let context = storage.scan_context(
            &request,
            &self.service,
            Arc::new(move || turn.cooperate().into_optional_wait()),
        )?;
        let cancellation = context.cancellation.clone();
        let progress = Arc::new(Mutex::new(Progress::default()));
        let observed = progress.clone();
        let stream = async_stream::try_stream! {
            resources.checkpoint()?;
            let identity = FileIdentity::new(split.path, split.size, Some(split.modified_ms));
            let range = FileReadRange::bounded(split.start, split.length)?;
            let file = storage.open(&request, identity, &context.cancellation).await?;
            let mut reader = Reader::open(file, range, options, context, Requested {columns:&columns, partition:split.partition.as_ref(),by_name,zone}, &resources).await?;
            observed.lock().expect("Hive stream progress").reader_bytes = reader.memory.bytes();
            while let Some(page) = reader.next(&resources, &observed).await? {
                yield page;
            }
        };
        Ok(Box::pin(Pages {
            stream: stream.boxed(),
            progress,
            cancellation,
        }))
    }
}
impl Stream for Pages {
    type Item = Result<SourcePage, Error>;
    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let next = self.stream.as_mut().poll_next(cx);
        if matches!(next, Poll::Ready(None | Some(Err(_)))) {
            self.stream = futures::stream::empty().boxed();
            self.progress
                .lock()
                .expect("Hive stream progress")
                .reader_bytes = 0;
        }
        next
    }
}
impl ConnectorPageStream for Pages {
    fn metrics(&self) -> PageSourceMetrics {
        self.progress.lock().expect("Hive stream progress").metrics
    }
    fn first_file_batch(&self) -> Option<FileReaderFirstBatch> {
        self.progress.lock().expect("Hive stream progress").first
    }
    fn memory_usage_bytes(&self) -> u64 {
        self.progress
            .lock()
            .expect("Hive stream progress")
            .reader_bytes
    }
    fn close(self: Pin<Box<Self>>) -> BoxFuture<'static, Result<(), Error>> {
        self.cancellation.cancel();
        drop(self);
        Box::pin(async { Ok(()) })
    }
}

#[cfg(test)]
mod tests;
