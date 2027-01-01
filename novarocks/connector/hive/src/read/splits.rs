// SPDX-License-Identifier: Apache-2.0

//! A listing entry owns an independent sequence of ranges. Returning a batch
//! never loses a partially split file or requires reading the next page.
use super::*;
use futures::{StreamExt, stream::BoxStream};
use novarocks_fs::FileCancellation;
use std::task::{Context, Poll, Waker};

// HiveConfig.getParquetMaxSplitSize and HiveSplitSource in Trino 484.
const PARQUET_SPLIT_BYTES: u64 = 120 * 1024 * 1024;

fn length(remaining: u64) -> u64 {
    if remaining <= PARQUET_SPLIT_BYTES {
        remaining
    } else if remaining <= 2 * PARQUET_SPLIT_BYTES {
        remaining / 2
    } else {
        PARQUET_SPLIT_BYTES
    }
}
mod listing;
mod symlink;
use crate::properties::SESSION_IGNORE_ABSENT;
use listing::{prefix, visible};
use novarocks_connector_types::ConnectorValue;
struct File {
    partition: Option<partition::Selected>,
    path: String,
    size: u64,
    modified_ms: i64,
    start: u64,
}
impl File {
    fn take(&mut self, id: Id) -> Split {
        let start = self.start;
        let length = length(self.size - start);
        self.start += length;
        Split {
            partition: self.partition.clone(),
            id,
            path: self.path.clone(),
            size: self.size,
            modified_ms: self.modified_ms,
            start,
            length,
        }
    }
}
impl Split {
    pub(super) fn belongs_to(&self, table: &Table) -> bool {
        let directory = match (&table.directory, &self.partition) {
            (Some(path), None) => path,
            (None, Some(part))
                if !part.name.is_empty() && !part.directory.location().is_empty() =>
            {
                &part.directory
            }
            _ => return false,
        };
        self.id == table.id
            && match directory {
                Directory::Data(root) => visible(&prefix(root), &self.path, table.recursive),
                // The FE resolves the exact target. The worker opens that target
                // under its own authority, never relative to the manifest.
                Directory::Symlink(_) => symlink::target_parent(&self.path).is_ok(),
            }
    }
}

struct Source {
    runtime: tokio::runtime::Handle,
    id: Id,
    files: Option<BoxStream<'static, Result<File, Error>>>,
    file: Option<File>,
    stop: FileCancellation,
    failure: Option<Error>,
    waiting: Option<Waker>,
}
impl Source {
    fn stop(&mut self) {
        self.stop.cancel();
        self.files = None;
        self.file = None;
        if let Some(waker) = self.waiting.take() {
            waker.wake();
        }
    }
    fn poll(
        &mut self,
        cx: &mut Context<'_>,
        max: usize,
    ) -> Poll<Result<ConnectorSplitBatch<Split>, Error>> {
        if let Some(error) = &self.failure {
            return Poll::Ready(Err(error.clone()));
        }
        if max == 0 {
            return Poll::Ready(Err(invalid()));
        }
        let mut splits = Vec::new();
        while splits.len() < max {
            let Some(stream) = self.files.as_mut() else {
                break;
            };
            self.stop.check()?;
            if let Some(file) = self.file.as_mut() {
                splits.push(file.take(self.id));
                if file.start == file.size {
                    self.file = None;
                }
                continue;
            }
            // The split scheduler polls on a connector thread. Object listing
            // needs the owning FE reactor for both HTTP and request deadlines.
            let next = {
                let _entered = self.runtime.enter();
                stream.as_mut().poll_next(cx)
            };
            match next {
                Poll::Ready(Some(result)) => self.file = Some(result?),
                Poll::Ready(None) => self.files = None,
                Poll::Pending if splits.is_empty() => return Poll::Pending,
                Poll::Pending => break,
            }
        }
        Poll::Ready(Ok(ConnectorSplitBatch::new(splits, self.files.is_none())))
    }
}
impl TypedConnectorSplitSource<Runtime> for Source {
    fn next_batch(
        &mut self,
        _: usize,
        _: &DynamicFilterSnapshot<Key>,
    ) -> Result<ConnectorSplitBatch<Split>, Error> {
        Err(unavailable(
            "Hive listing requires a polling split coordinator",
        ))
    }
    fn poll_next_batch(
        &mut self,
        cx: &mut Context<'_>,
        max_size: usize,
        _: &DynamicFilterSnapshot<Key>,
    ) -> Poll<Result<ConnectorSplitBatch<Split>, Error>> {
        // The stream registers the job waker with the actual I/O before
        // returning Pending. Retain it here for an explicit close as well.
        self.waiting = None;
        let result = self.poll(cx, max_size);
        match &result {
            Poll::Pending => self.waiting = Some(cx.waker().clone()),
            Poll::Ready(Err(error)) => {
                self.failure = Some(error.clone());
                self.stop();
            }
            Poll::Ready(Ok(_)) => {}
        }
        result
    }
    fn is_finished(&self) -> bool {
        self.files.is_none() && self.failure.is_none()
    }
    fn close(&mut self) -> Result<(), Error> {
        self.stop();
        self.failure = None;
        Ok(())
    }
}

// Only one directory listing is live. Yield the selected identity with the
// file, so the next partition cannot change a range already in flight.
fn files(
    listing: Arc<Listing>,
    request: ConnectorRequestContext,
    table: Table,
    ignore_absent: bool,
    stop: FileCancellation,
) -> BoxStream<'static, Result<File, Error>> {
    Box::pin(async_stream::try_stream! {
        let mut partitions = table.partitions.as_ref()
            .map(|p| p.load(&listing, &request, &stop, &table));
        loop {
            stop.check()?;
            let selected = if let Some(parts) = &mut partitions {
                let Some(part) = parts.next().await else { break };
                Some(part?)
            } else {
                None
            };
            let directory = match &selected {
                Some(p) => &p.directory,
                None => table.directory.as_ref().ok_or_else(invalid)?,
            };
            let mut entries = match directory {
                Directory::Data(root) => listing::files(&listing, &request, root, table.recursive, ignore_absent, &stop),
                Directory::Symlink(root) => symlink::files(&listing, &request, root, &stop),
            };
            while let Some(entry) = entries.next().await {
                stop.check()?;
                let listing::Status { path, size, modified_ms } = entry?;
                if size > 0 {
                    yield File { path, size, modified_ms, start: 0, partition: selected.clone() };
                }
            }
            if partitions.is_none() {
                break;
            }
        }
    })
}

impl TypedConnectorSplitManager for Runtime {
    fn get_splits<'a>(
        &'a self,
        session: &'a ConnectorSession,
        table: &'a Table,
        _: &'a [Assignment<Key>],
        _: &'a BTreeSet<Key>,
        _: &'a Constraint<Key>,
    ) -> BoxFuture<'a, Result<Box<dyn TypedConnectorSplitSource<Self>>, Error>> {
        Box::pin(async move {
            if table.blocked {
                return Err(unavailable(
                    "HIVE_TABLE_READ_ONLY: Hive table is not readable",
                ));
            }
            let listing = self.listing.as_ref().ok_or_else(invalid)?;
            let request = self.request.as_ref().ok_or_else(invalid)?;
            let ignore_absent = match session.property(SESSION_IGNORE_ABSENT) {
                Some(ConnectorValue::Boolean(v)) => *v,
                None => listing.settings.ignore_absent,
                _ => return Err(invalid()),
            };
            let stop = FileCancellation::from_connector_request(request);
            Ok(Box::new(Source {
                runtime: listing.runtime.clone(),
                id: table.id,
                files: Some(files(
                    listing.clone(),
                    request.clone(),
                    table.clone(),
                    ignore_absent,
                    stop.clone(),
                )),
                file: None,
                stop,
                failure: None,
                waiting: None,
            }) as Box<dyn TypedConnectorSplitSource<Self>>)
        })
    }
}

#[cfg(test)]
mod tests;
