// SPDX-License-Identifier: Apache-2.0

//! The coordinator enumerates names or the single parameter row. A worker
//! receives only the requested values, never the original HMS observation.
mod columns;
#[cfg(test)]
mod tests;

use super::*;
use crate::metadata_table::properties;
use arrow_array::{ArrayRef, Int32Array};
use futures::{FutureExt, Stream, StreamExt, stream::BoxStream};
use novarocks_connector_api::connector::{ConnectorExecutionResources, ConnectorResourceClass};
use novarocks_connector_types::{PartitionFilter, TupleDomain};
use novarocks_fs::FileCancellation;
use std::{
    pin::Pin,
    task::{Context, Poll},
};

pub(super) enum Prepared {
    Partitions(Box<partition::MetadataPartitions>),
    Properties(Vec<String>),
}

pub(super) async fn prepare(
    kind: MetadataTable,
    source: &Binding,
    catalog: &Catalog,
    request: &ConnectorRequestContext,
    filter: Option<&PartitionFilter>,
) -> Result<(Vec<FieldRead>, Prepared), Error> {
    let stop = FileCancellation::from_connector_request(request);
    stop.check()?;
    let table = &source.original;
    match kind {
        MetadataTable::Properties => {
            let fields = source
                .columns
                .iter()
                .map(|column| FieldRead {
                    name: column.name.clone(),
                    ordinal: column.ordinal,
                    paths: Vec::new(),
                    ty: PhysicalType::Property,
                })
                .collect();
            let values = properties(table.parameters.as_ref())
                .into_iter()
                .map(|(_, value)| value.to_owned())
                .collect();
            stop.check()?;
            Ok((fields, Prepared::Properties(values)))
        }
        MetadataTable::Partitions => {
            let keys = table
                .partition_keys
                .as_deref()
                .filter(|keys| !keys.is_empty())
                .ok_or_else(invalid)?;
            let plan = partition::Plan::bind(table, 0, keys)?;
            let fields = plan.keys.clone();
            // Trino's PartitionsSystemTableProvider passes only a domain to
            // the partition manager. The engine keeps the entire residual.
            let all = TupleDomain::all();
            let rows = plan
                .metadata(
                    &catalog.client,
                    request,
                    catalog.partitions,
                    table,
                    filter.map_or(&all, |f| &f.summary),
                )
                .await?;
            stop.check()?;
            Ok((fields, Prepared::Partitions(Box::new(rows))))
        }
    }
}

// Trino 484 RecordPageSource.ROWS_PER_REQUEST and PageBuilderStatus's
// default page size. A single large row still makes progress.
const PAGE_ROWS: usize = 4096;
const PAGE_BYTES: usize = 1024 * 1024;

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Column {
    ordinal: usize,
    values: Vec<String>,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Batch {
    id: Id,
    kind: MetadataTable,
    rows: usize,
    columns: Vec<Column>,
}

impl Batch {
    fn new(id: Id, kind: MetadataTable, ordinals: &[usize]) -> Self {
        Self {
            id,
            kind,
            rows: 0,
            columns: ordinals
                .iter()
                .map(|&ordinal| Column {
                    ordinal,
                    values: Vec::new(),
                })
                .collect(),
        }
    }

    fn append(&mut self, row: &[String]) -> Result<usize, Error> {
        let mut bytes = 0;
        for column in &mut self.columns {
            let value = row.get(column.ordinal).ok_or_else(invalid)?;
            bytes += size_of::<String>() + value.len();
            column.values.push(value.clone());
        }
        self.rows += 1;
        Ok(bytes)
    }

    pub(super) fn heap_bytes(&self) -> usize {
        // Split facts cross the wire. Spare capacity is local to each allocation.
        self.columns.len() * size_of::<Column>()
            + self
                .columns
                .iter()
                .map(|column| {
                    column.values.len() * size_of::<String>()
                        + column.values.iter().map(String::len).sum::<usize>()
                })
                .sum::<usize>()
    }

    pub(super) fn valid(&self) -> bool {
        (1..=PAGE_ROWS).contains(&self.rows)
            && (self.kind != MetadataTable::Properties || self.rows == 1)
            && self.columns.iter().all(|c| c.values.len() == self.rows)
    }

    fn belongs_to(&self, table: &Table) -> bool {
        table.id == self.id
            && table.metadata_kind == Some(self.kind)
            && self.columns.len() == table.columns.len()
            && self
                .columns
                .iter()
                .zip(&table.columns)
                .all(|(column, field)| {
                    column.ordinal == field.ordinal
                        && matches!(
                            (self.kind, &field.ty),
                            (MetadataTable::Partitions, PhysicalType::Partition(_))
                                | (MetadataTable::Properties, PhysicalType::Property)
                        )
                })
    }
}

fn batches(
    prepared: Arc<Prepared>,
    id: Id,
    ordinals: Vec<usize>,
    stop: FileCancellation,
) -> BoxStream<'static, Result<Batch, Error>> {
    Box::pin(async_stream::try_stream! {
        stop.check()?;
        match prepared.as_ref() {
            Prepared::Properties(values) => {
                let mut batch = Batch::new(id, MetadataTable::Properties, &ordinals);
                batch.append(values)?;
                yield batch;
            }
            Prepared::Partitions(partitions) => {
                let mut rows = partitions.rows(&stop).peekable();
                while rows.peek().is_some() {
                    let mut batch = Batch::new(id, MetadataTable::Partitions, &ordinals);
                    let mut bytes = 0;
                    for row in rows.by_ref().take(PAGE_ROWS) {
                        bytes += batch.append(&row?)?;
                        if bytes >= PAGE_BYTES {
                            break;
                        }
                    }
                    yield batch;
                }
            }
        }
    })
}

struct Source(Option<BoxStream<'static, Result<Batch, Error>>>);

pub(super) fn splits(
    table: &Table,
    request: &ConnectorRequestContext,
) -> Result<Box<dyn TypedConnectorSplitSource<Runtime>>, Error> {
    let stop = FileCancellation::from_connector_request(request);
    stop.check()?;
    let prepared = table.metadata.clone().ok_or_else(invalid)?;
    let ordinals = table.columns.iter().map(|c| c.ordinal).collect();
    Ok(Box::new(Source(Some(batches(
        prepared, table.id, ordinals, stop,
    )))))
}

impl TypedConnectorSplitSource<Runtime> for Source {
    fn next_batch(
        &mut self,
        max_size: usize,
        _: &DynamicFilterSnapshot<Key>,
    ) -> Result<ConnectorSplitBatch<Split>, Error> {
        let Some(stream) = &mut self.0 else {
            return Ok(ConnectorSplitBatch::finished());
        };
        if max_size == 0 {
            return Ok(ConnectorSplitBatch::empty());
        }
        // The generator owns its product cursor and only yields in-memory
        // batches. Name lookup finished in prepare, so there is no I/O wait.
        let Some(batch) = stream.next().now_or_never().ok_or_else(invalid)? else {
            self.0 = None;
            return Ok(ConnectorSplitBatch::finished());
        };
        Ok(ConnectorSplitBatch::new(
            vec![Split::Metadata(batch?)],
            false,
        ))
    }

    fn is_finished(&self) -> bool {
        self.0.is_none()
    }

    fn close(&mut self) -> Result<(), Error> {
        self.0 = None;
        Ok(())
    }
}

pub(super) fn pages(
    table: &Table,
    batch: &Batch,
    resources: &ConnectorExecutionResources,
) -> Result<OwnedConnectorPageStream, Error> {
    resources.checkpoint()?;
    if !batch.belongs_to(table) {
        return Err(invalid());
    }
    let mut output: Vec<ArrayRef> = Vec::with_capacity(batch.columns.len().max(1));
    if batch.columns.is_empty() {
        output.push(Arc::new(Int32Array::from_value(1, batch.rows)));
    }
    for (column, field) in batch.columns.iter().zip(&table.columns) {
        resources.checkpoint()?;
        output.push(columns::array(&field.ty, &column.values)?);
    }
    let bytes = output
        .iter()
        .map(|a| a.get_array_memory_size() as u64)
        .sum();
    let owner = resources.try_reserve(ConnectorResourceClass::ReaderOutput, bytes)?;
    let page = SourcePage::try_new_accounted(batch.rows, output, owner.into_output(bytes)?)?;
    Ok(Box::pin(Pages {
        page: Some(page),
        resources: resources.clone(),
        metrics: PageSourceMetrics::default(),
    }))
}

struct Pages {
    page: Option<SourcePage>,
    resources: ConnectorExecutionResources,
    metrics: PageSourceMetrics,
}

impl Stream for Pages {
    type Item = Result<SourcePage, Error>;

    fn poll_next(mut self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let Some(page) = self.page.take() else {
            return Poll::Ready(None);
        };
        self.resources.checkpoint()?;
        self.metrics.completed_positions = page.position_count() as u64;
        Poll::Ready(Some(Ok(page)))
    }
}

impl ConnectorPageStream for Pages {
    fn metrics(&self) -> PageSourceMetrics {
        self.metrics
    }

    fn memory_usage_bytes(&self) -> u64 {
        self.page
            .as_ref()
            .map_or(0, SourcePage::retained_size_in_bytes)
    }

    fn close(self: Pin<Box<Self>>) -> BoxFuture<'static, Result<(), Error>> {
        drop(self);
        Box::pin(async { Ok(()) })
    }
}
