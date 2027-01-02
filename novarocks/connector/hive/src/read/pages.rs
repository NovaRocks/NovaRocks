// SPDX-License-Identifier: Apache-2.0

//! Resolve against the original file. Decode each projected physical leaf
//! once, then restore logical order and repeated assignments.
// Design: ADR-0503 (docs/adr/ADR-0503-reuse-scan-membership-at-file-open.md)
mod dynamic;
use super::*;
use crate::properties::parquet::{self as settings, Settings as ParquetSettings};
use arrow_array::{ArrayRef, FixedSizeBinaryArray, Int32Array};
use futures::{Stream, StreamExt, stream::BoxStream};
use novarocks_connector_api::connector::{ConnectorExecutionResources, ConnectorResourceClass};
use novarocks_connector_types::{ConnectorValue, TupleDomain};
use novarocks_fs::{
    FileCancellation, FileFormat, FileIdentity, FileProjection, FileRangeService, FileReadRange,
    FileReadRequest, ParquetInterpretationPolicy, ParquetLeafBatch, ParquetLeafReader,
    ReaderSizing,
};
use novarocks_scalar_types::{TemporalCarrier, TemporalMicros, TemporalValue, TimeZoneKey};
use parquet::schema::types::SchemaDescriptor;
use std::{
    pin::Pin,
    sync::Mutex,
    task::{Context, Poll},
};
use temporal::Zone;

pub(crate) struct Factory {
    pub(crate) zone: Zone,
    pub(crate) options: ParquetSettings,
    pub(crate) storage: Arc<RoleStorage>,
    pub(crate) service: Arc<FileRangeService>,
}
struct Provider {
    zone: Zone,
    options: ParquetSettings,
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
    split: Box<FileSplit>,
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
    Constant(partition::Constant),
    Modified([u8; 14]),
}

impl FileSplit {
    fn constant(&self, field: &FieldRead) -> Result<Output, Error> {
        match field.ty {
            PhysicalType::Partition(key) => {
                let raw = self
                    .partition
                    .as_ref()
                    .and_then(|p| p.values.get(&field.ordinal))
                    .ok_or_else(invalid)?;
                Ok(Output::Constant(key.prefill(raw)?))
            }
            PhysicalType::Hidden(hidden) => self.hidden(hidden),
            PhysicalType::File(_) | PhysicalType::Property => Err(invalid()),
        }
    }

    fn hidden(&self, column: Hidden) -> Result<Output, Error> {
        let value = match column {
            Hidden::Path => ConnectorValue::Varchar(self.path.as_str().into()),
            Hidden::Size => ConnectorValue::BigInt(
                i64::try_from(self.size)
                    .map_err(|_| Error::new(Kind::CorruptData, "Hive file size exceeds BIGINT"))?,
            ),
            Hidden::Partition => {
                let part = self.partition.as_ref().ok_or_else(invalid)?;
                ConnectorValue::Varchar(part.name.as_str().into())
            }
            Hidden::Modified => {
                // The storage timestamp is already a UTC instant, independent
                // of the zone used to interpret Parquet wall-clock values.
                let range = || {
                    Error::new(
                        Kind::CorruptData,
                        "Hive file modification time out of range",
                    )
                };
                let micros = self.modified_ms.checked_mul(1_000).ok_or_else(range)?;
                let value = TemporalValue::TimestampWithTimeZone {
                    instant: TemporalMicros::whole_micros(micros),
                    zone: TimeZoneKey::UTC,
                };
                let carrier = value
                    .to_carrier(Hidden::modified_type())
                    .map_err(|_| range())?;
                let TemporalCarrier::ZonedTimestamp(bytes) = carrier else {
                    return Err(invalid());
                };
                return Ok(Output::Modified(bytes));
            }
        };
        Ok(Output::Constant(partition::Constant::Value(value)))
    }
}
impl Projection {
    fn bind(schema: &SchemaDescriptor, requested: Requested<'_>) -> Result<Self, Error> {
        let roots = nested::Branch::roots(schema);
        let mut binding = nested::Binding {
            schema,
            leaves: BTreeSet::new(),
        };
        let mut output = Vec::with_capacity(requested.columns.len());
        let partition = requested.split.partition.as_ref();
        for field in requested.columns {
            let PhysicalType::File(target) = &field.ty else {
                output.push(requested.split.constant(field)?);
                continue;
            };
            let root = if requested.by_name {
                nested::Branch::named(&roots, &field.name)
            } else {
                roots.get(field.ordinal)
            };
            let layout = target.layout()?;
            let node = match root {
                Some(root) => {
                    let source = partition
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
                Output::Constant(value) => value.repeat(rows)?,
                Output::Modified(bytes) => Arc::new(
                    FixedSizeBinaryArray::try_new(
                        bytes.len() as i32,
                        bytes.repeat(rows).into(),
                        None,
                    )
                    .map_err(|_| invalid())?,
                ),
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
        options: ParquetSettings,
        context: novarocks_fs::FileReadContext,
        requested: Requested<'_>,
        domains: TupleDomain<Key>,
        resources: &ConnectorExecutionResources,
    ) -> Result<Self, Error> {
        resources.checkpoint()?;
        let size = file.identity().file_size();
        let small = (1..=options.leaf.small_file_threshold).contains(&size);
        let reserve = |bytes| resources.try_reserve(ConnectorResourceClass::ReaderState, bytes);
        let retained = small.then(|| reserve(size)).transpose()?;
        let sizing = options.sizing;
        let footer = options
            .leaf
            .read_footer(FileReadRequest {
                file,
                format: FileFormat::Parquet(
                    ParquetInterpretationPolicy::DerivedByteRepresentation {
                        preserve_top_level_dictionary: false,
                    },
                ),
                range,
                projection: FileProjection::All,
                sizing,
                predicates: Arc::new([]),
                row_groups: None,
                options: options.io,
                prepared_input: None,
                context,
            })
            .await?;
        // Range readers retain no whole-file probe. The metadata is
        // their first allocation, followed by each selected row group.
        let metadata = footer.metadata().memory_size() as u64;
        let mut memory = match retained {
            Some(mut memory) => {
                memory.try_grow(metadata)?;
                memory
            }
            None => reserve(metadata)?,
        };
        let columns = requested.columns;
        let id = requested.split.id;
        let projection =
            Projection::bind(footer.metadata().file_metadata().schema_descr(), requested)?;
        let predicates: Arc<[_]> = if options.ignore_statistics {
            Arc::new([])
        } else {
            projection.leaf_predicates(id, columns, &domains)
        };
        let inner = footer
            .open_leaves(projection.leaves.clone(), predicates)
            .await?;
        if inner.metadata_bytes() > metadata {
            memory.try_grow(inner.metadata_bytes() - metadata)?;
        }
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
                .saturating_add(self.inner.next_group_bytes()?);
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

// The scan carries only the six session-dependent values. Footer, page
// and range limits remain local to the installed worker catalog.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ParquetExecution {
    ignore_statistics: bool,
    column_index: bool,
    bloom: bool,
    small: u64,
    rows: std::num::NonZeroUsize,
    bytes: u64,
}

impl ParquetExecution {
    pub(super) fn validate(&self) -> Result<(), Error> {
        if i32::try_from(self.rows.get())
            .ok()
            .and_then(settings::row_count)
            .is_none()
            || self.small > settings::MAX_SMALL_FILE_BYTES
        {
            return Err(invalid());
        }
        Ok(())
    }

    fn apply(&self, mut settings: ParquetSettings) -> ParquetSettings {
        settings.ignore_statistics = self.ignore_statistics;
        settings.io.enable_parquet_reader_page_index = self.column_index;
        settings.leaf.use_bloom_filter = self.bloom;
        settings.leaf.small_file_threshold = self.small;
        settings.sizing.max_read_rows = self.rows;
        settings.sizing.max_read_bytes = self.bytes;
        settings
    }
}

impl ParquetSettings {
    pub(super) fn freeze(self, session: &ConnectorSession) -> Result<ParquetExecution, Error> {
        use settings::*;
        let flag = |name, default| match session.property(name) {
            Some(ConnectorValue::Boolean(v)) => Ok(*v),
            None => Ok(default),
            _ => Err(invalid()),
        };
        let bytes = |name, key, default| match session.property(name) {
            Some(ConnectorValue::Varchar(v)) => size(key, v).ok_or_else(invalid),
            None => Ok(default),
            _ => Err(invalid()),
        };
        let rows = match session.property(SESSION_ROWS) {
            Some(ConnectorValue::Integer(n)) => row_count(*n).ok_or_else(invalid)?,
            None => self.sizing.max_read_rows,
            _ => return Err(invalid()),
        };
        Ok(ParquetExecution {
            ignore_statistics: flag(SESSION_IGNORE, self.ignore_statistics)?,
            column_index: flag(SESSION_INDEX, self.io.enable_parquet_reader_page_index)?,
            bloom: flag(SESSION_BLOOM, self.leaf.use_bloom_filter)?,
            small: bytes(SESSION_SMALL, SMALL, self.leaf.small_file_threshold)?,
            bytes: bytes(SESSION_BLOCK, BLOCK, self.sizing.max_read_bytes)?,
            rows,
        })
    }
}

impl TypedConnectorPageSourceProvider<Runtime> for Provider {
    fn create_page_stream(
        &self,
        _: &ConnectorSession,
        table: &Table,
        execution: Option<&ParquetExecution>,
        split: &Split,
        _: u64,
        keys: &[Assignment<Key>],
        filter: &Arc<dyn DynamicFilter<Key>>,
        turn: &ConnectorTurn,
    ) -> Result<OwnedConnectorPageStream, Error> {
        if table.keys().iter().ne(keys.iter().map(Assignment::column)) {
            return Err(invalid());
        }
        let split = match split {
            Split::Metadata(batch) => return metadata::pages(table, batch, &self.resources),
            Split::File(file) if table.metadata_kind.is_none() && file.belongs_to(table) => {
                file.clone()
            }
            Split::File(_) => return Err(invalid()),
        };
        let columns = table.columns.clone();
        let predicates = table.file_domains.clone();
        let by_name = table.by_name;
        let zone = self.zone;
        let resources = self.resources.clone();
        let request = self.request.clone();
        let options = execution.ok_or_else(invalid)?.apply(self.options);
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
        let filter = filter.clone();
        let stream = async_stream::try_stream! {
            resources.checkpoint()?;
            let identity = FileIdentity::new(split.path.clone(), split.size, Some(split.modified_ms));
            let range = FileReadRange::bounded(split.start, split.length)?;
            let file = storage.open(&request, identity, &context.cancellation).await?;
            context.check_active()?;
            let selected = dynamic::before_open(&split, &columns, filter.as_ref())?;
            drop(filter);
            context.check_active()?;
            let Some(domains) = selected else { return };
            let domains=predicates.intersect(split.id,domains)?;
            if domains.is_none(){return;}
            let requested = Requested { columns: &columns, split, by_name, zone };
            let mut reader = Reader::open(
                file, range, options, context, requested, domains, &resources,
            ).await?;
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
