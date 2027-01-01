// SPDX-License-Identifier: Apache-2.0

//! A listing entry owns an independent sequence of ranges. Returning a batch
//! never loses a partially split file or requires reading the next page.
use super::*;
use novarocks_fs::{FileCancellation, FsListStream};
use std::task::{Context, Poll};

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
fn prefix(directory: &str) -> String {
    if directory.ends_with('/') {
        directory.to_owned()
    } else {
        format!("{directory}/")
    }
}
fn visible(root: &str, path: &str) -> bool {
    path.strip_prefix(root).is_some_and(|name| {
        !name.is_empty() && !name.starts_with(['.', '_']) && !name.contains('/')
    })
}
struct File {
    path: String,
    size: u64,
    start: u64,
}
impl File {
    fn take(&mut self, id: Id) -> Split {
        let start = self.start;
        let length = length(self.size - start);
        self.start += length;
        Split {
            id,
            path: self.path.clone(),
            size: self.size,
            start,
            length,
        }
    }
}
impl Split {
    pub(super) fn belongs_to(&self, table: &Table) -> bool {
        self.id == table.id && visible(&prefix(&table.directory), &self.path)
    }
}

struct Source {
    runtime: tokio::runtime::Handle,
    id: Id,
    root: String,
    files: Option<FsListStream>,
    file: Option<File>,
    stop: FileCancellation,
    failure: Option<Error>,
}
impl Source {
    fn stop(&mut self) {
        self.stop.cancel();
        self.files = None;
        self.file = None;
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
                Poll::Ready(Some(result)) => {
                    let (path, size, is_dir) = result?.into_parts();
                    if !is_dir && size > 0 && visible(&self.root, &path) {
                        self.file = Some(File {
                            path,
                            size,
                            start: 0,
                        });
                    }
                }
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
        let result = self.poll(cx, max_size);
        if let Poll::Ready(Err(error)) = &result {
            self.failure = Some(error.clone());
            self.stop();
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

impl TypedConnectorSplitManager for Runtime {
    fn get_splits<'a>(
        &'a self,
        _: &'a ConnectorSession,
        table: &'a Table,
        _: &'a [Assignment<Key>],
        _: &'a BTreeSet<Key>,
        _: &'a Constraint<Key>,
    ) -> BoxFuture<'a, Result<Box<dyn TypedConnectorSplitSource<Self>>, Error>> {
        Box::pin(async move {
            let listing = self.listing.as_ref().ok_or_else(invalid)?;
            let request = self.request.as_ref().ok_or_else(invalid)?;
            let stop = FileCancellation::from_connector_request(request);
            let files = {
                let mut open = std::pin::pin!(listing.storage.list(
                    request,
                    &table.directory,
                    false,
                    &stop
                ));
                futures::future::poll_fn(|cx| {
                    let _entered = listing.runtime.enter();
                    open.as_mut().poll(cx)
                })
                .await?
            };
            Ok(Box::new(Source {
                runtime: listing.runtime.clone(),
                id: table.id,
                root: prefix(&table.directory),
                files: Some(files),
                file: None,
                stop,
                failure: None,
            }) as Box<dyn TypedConnectorSplitSource<Self>>)
        })
    }
}

#[cfg(test)]
mod tests;
