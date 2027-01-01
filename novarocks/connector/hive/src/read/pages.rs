// SPDX-License-Identifier: Apache-2.0

//! Projection is resolved against the original footer by name. The underlying
//! decoder returns each physical root once in file order.
use super::*;
use arrow_array::{ArrayRef, Int32Array, RecordBatch};
use futures::{Stream, StreamExt, stream::BoxStream};
use novarocks_connector_api::connector::{ConnectorExecutionResources, ConnectorResourceClass};
use novarocks_fs::{
    FileCancellation, FileFormat, FileIdentity, FileProjection, FileRangeService, FileReadRange,
    FileReadRequest, FileReaderOptions, ParquetInterpretationPolicy, ReaderSizing,
    open_footer_read, read_parquet_footer_async,
};
use std::{
    collections::BTreeMap,
    num::NonZeroUsize,
    pin::Pin,
    sync::Mutex,
    task::{Context, Poll},
};

pub(crate) struct Factory {
    pub(crate) options: FileReaderOptions,
    pub(crate) storage: Arc<RoleStorage>,
    pub(crate) service: Arc<FileRangeService>,
}
struct Provider {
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
            options: self.options,
            storage: self.storage.clone(),
            service: self.service.clone(),
            request: request.clone(),
            resources,
        }))
    }
}

#[derive(Debug)]
struct Projection {
    roots: Vec<usize>,
    output: Vec<Output>,
}
#[derive(Debug)]
enum Output {
    File(usize),
    Key(partition::Constant),
}
impl Projection {
    fn bind(
        schema: &Schema,
        columns: &[FieldRead],
        partition: Option<&partition::Selected>,
    ) -> Result<Self, Error> {
        let mut physical = BTreeMap::new();
        for (i, field) in schema.fields().iter().enumerate() {
            if physical.insert(field.name().to_lowercase(), i).is_some() {
                return Err(Error::new(
                    Kind::CorruptData,
                    "Duplicate Hive Parquet field name",
                ));
            }
        }
        let mut requested = Vec::with_capacity(columns.len());
        for c in columns {
            if let PhysicalType::Partition(key) = c.ty {
                let raw = partition
                    .and_then(|p| p.values.get(&c.ordinal))
                    .ok_or_else(invalid)?;
                requested.push(Output::Key(key.prefill(raw)?));
                continue;
            }
            let &index = physical
                .get(&c.name)
                .ok_or_else(|| unavailable("Missing Hive Parquet column"))?;
            let ty = schema.field(index).data_type();
            if !matches!(
                (c.ty, ty),
                (PhysicalType::File(Scalar::Bigint), DataType::Int64)
                    | (PhysicalType::File(Scalar::String), DataType::Utf8)
            ) {
                return Err(unavailable("Hive and Parquet column types differ"));
            }
            requested.push(Output::File(index));
        }
        let mut roots: Vec<_> = requested
            .iter()
            .filter_map(|o| match o {
                Output::File(i) => Some(*i),
                Output::Key(_) => None,
            })
            .collect();
        roots.sort_unstable();
        roots.dedup();
        let output = requested
            .into_iter()
            .map(|o| match o {
                Output::File(i) => Output::File(roots.binary_search(&i).expect("requested root")),
                key => key,
            })
            .collect();
        Ok(Self { roots, output })
    }
    fn page(
        &self,
        batch: &RecordBatch,
        resources: &ConnectorExecutionResources,
    ) -> Result<SourcePage, Error> {
        resources.checkpoint()?;
        let rows = batch.num_rows();
        let output: Vec<ArrayRef> = if self.output.is_empty() {
            // SQL uses the internal non-null count channel. The decoder got no physical columns.
            vec![Arc::new(Int32Array::from_value(1, rows))]
        } else {
            self.output
                .iter()
                .map(|slot| match slot {
                    Output::File(i) => Ok(batch.column(*i).clone()),
                    Output::Key(k) => k.repeat(rows),
                })
                .collect::<Result<_, Error>>()?
        };
        let bytes = if self.output.is_empty() {
            output[0].get_array_memory_size()
        } else {
            batch.get_array_memory_size()
                + self
                    .output
                    .iter()
                    .zip(&output)
                    .filter(|(slot, _)| matches!(slot, Output::Key(_)))
                    .map(|(_, array)| array.get_array_memory_size())
                    .sum::<usize>()
        } as u64;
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
    inner: novarocks_fs::AsyncFileBatchReader,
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
        columns: &[FieldRead],
        partition: Option<&partition::Selected>,
        resources: &ConnectorExecutionResources,
    ) -> Result<Self, Error> {
        resources.checkpoint()?;
        let size = file.identity().file_size();
        let small = if size <= novarocks_fs::SMALL_FILE_PROBE_MAX_BYTES {
            size
        } else {
            0
        };
        let mut memory = resources.try_reserve(ConnectorResourceClass::ReaderState, small)?;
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
        memory.try_grow(footer.metadata().memory_size() as u64)?;
        let projection = Projection::bind(footer.schema(), columns, partition)?;
        let inner = open_footer_read(
            footer,
            FileProjection::RootIndices(projection.roots.clone()),
            Arc::new([]),
        )
        .await?;
        Ok(Self {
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
        let next = self.inner.next_batch().await;
        let metrics = self.inner.metrics_snapshot();
        let mut p = progress.lock().expect("Hive stream progress");
        p.metrics.completed_bytes = metrics.bytes_read;
        p.metrics.completed_positions = metrics.rows_decoded;
        p.metrics.file = metrics.into();
        let Some(batch) = next? else {
            self.inner.close()?;
            return Ok(None);
        };
        if let Some(reader_batch_rows) = self.inner.reader_batch_rows()
            && batch.batch.num_rows() != 0
        {
            p.first.get_or_insert(FileReaderFirstBatch {
                max_read_rows: self.sizing.max_read_rows.get(),
                max_read_bytes: self.sizing.max_read_bytes,
                reader_batch_rows,
                decoded_rows: batch.batch.num_rows(),
            });
        }
        drop(p);
        self.projection.page(&batch.batch, resources).map(Some)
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
            let mut reader = Reader::open(file, range, options, context, &columns, split.partition.as_ref(), &resources).await?;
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
