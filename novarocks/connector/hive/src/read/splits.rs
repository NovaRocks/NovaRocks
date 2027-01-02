// SPDX-License-Identifier: Apache-2.0

//! A listing entry owns an independent sequence of ranges. Returning a batch
//! never loses a partially split file or requires reading the next page.
use super::*;
use futures::{StreamExt, TryStreamExt, stream::BoxStream};
use novarocks_connector_types::{ConnectorValueType, TupleDomain};
use novarocks_fs::FileCancellation;
use std::collections::BTreeMap;
use std::task::{Context, Poll, Waker};
use std::time::Duration;
use tokio::sync::{SemaphorePermit, watch};

use crate::properties::{
    LoaderSettings, SESSION_DYNAMIC_FILTERING_WAIT_TIMEOUT, SESSION_MIN_WEIGHT,
    SESSION_PARQUET_SIZE, SESSION_SIZE, SESSION_WEIGHTED, SplitSettings,
    parse_dynamic_filtering_wait_timeout, split_size, valid_weight,
};
use novarocks_hive_metastore::Parameters;
mod rate;
use rate::Rate;

pub(super) const HEADER: &str = "skip.header.line.count";
pub(super) const FOOTER: &str = "skip.footer.line.count";
pub(super) fn can_split(table: Option<&Parameters>, storage: &Storage) -> Result<bool, Error> {
    let serde = storage.serde.as_ref().and_then(|s| s.parameters.as_ref());
    allow_ranges(table, serde)
}

fn allow_ranges(table: Option<&Parameters>, serde: Option<&Parameters>) -> Result<bool, Error> {
    let count = |key: &str| match table
        .and_then(|p| p.get(key))
        .or_else(|| serde.and_then(|p| p.get(key)))
    {
        None => Ok(0),
        Some(raw) => raw
            .parse::<i32>()
            .ok()
            .filter(|n| *n >= 0)
            .ok_or_else(|| bad_metadata("Invalid Hive header or footer count")),
    };
    Ok(count(FOOTER)? == 0 && count(HEADER)? <= 1)
}

pub(super) mod weight {
    use super::*;
    pub(crate) fn serialize<S: serde::Serializer>(
        weight: &SplitWeight,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        serializer.serialize_u64(weight.raw_value())
    }
    pub(crate) fn deserialize<'de, D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> Result<SplitWeight, D::Error> {
        SplitWeight::try_from_raw(u64::deserialize(deserializer)?).map_err(serde::de::Error::custom)
    }
}

impl SplitSettings {
    fn resolve(self, session: &ConnectorSession) -> Result<Self, Error> {
        let size = |name, default| match session.property(name) {
            Some(ConnectorValue::Varchar(text)) => split_size(text).ok_or_else(invalid),
            None => Ok(default),
            _ => Err(invalid()),
        };
        Ok(Self {
            general: size(SESSION_SIZE, self.general)?,
            parquet: size(SESSION_PARQUET_SIZE, self.parquet)?,
            weighted: match session.property(SESSION_WEIGHTED) {
                Some(ConnectorValue::Boolean(value)) => *value,
                None => self.weighted,
                _ => return Err(invalid()),
            },
            minimum: match session.property(SESSION_MIN_WEIGHT) {
                Some(ConnectorValue::Double(value)) if valid_weight(*value) => *value,
                None => self.minimum,
                _ => return Err(invalid()),
            },
        })
    }

    fn weight(self, length: u64) -> Result<SplitWeight, Error> {
        if !self.weighted {
            return Ok(SplitWeight::STANDARD);
        }
        SplitWeight::from_proportion((length as f64 / self.general as f64).clamp(self.minimum, 1.0))
    }
}

fn length(remaining: u64, bound: u64) -> u64 {
    if remaining <= bound {
        remaining
    } else if remaining <= bound.saturating_mul(2) {
        remaining / 2
    } else {
        bound
    }
}
mod cache;
pub(crate) use cache::DirectoryCache;
mod listing;
mod queue;
use queue::Queue;
mod symlink;
use crate::properties::SESSION_IGNORE_ABSENT;
use listing::{prefix, visible};
use novarocks_connector_types::ConnectorValue;
struct File {
    splittable: bool,
    partition: Option<partition::Selected>,
    path: String,
    size: u64,
    modified_ms: i64,
    start: u64,
}
impl File {
    fn take(&mut self, id: Id, settings: SplitSettings) -> Result<FileSplit, Error> {
        let start = self.start;
        let remaining = self.size - start;
        let length = if self.splittable {
            length(remaining, settings.parquet)
        } else {
            remaining
        };
        self.start += length;
        Ok(FileSplit {
            weight: settings.weight(length)?,
            partition: self.partition.clone(),
            id,
            path: self.path.clone(),
            size: self.size,
            modified_ms: self.modified_ms,
            start,
            length,
        })
    }
}
impl FileSplit {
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

impl LoaderSettings {
    fn dynamic_filter_wait(&self, session: &ConnectorSession) -> Result<Duration, Error> {
        let wait = match session.property(SESSION_DYNAMIC_FILTERING_WAIT_TIMEOUT) {
            Some(ConnectorValue::Varchar(text)) => {
                parse_dynamic_filtering_wait_timeout(text).ok_or_else(invalid)?
            }
            Some(_) => return Err(invalid()),
            // Displaying the session default rounds it to two decimal
            // places. Use the original catalog duration for the actual wait.
            None => self.wait,
        };
        wait.rounded_millis()
            .and_then(|millis| u64::try_from(millis).ok())
            .map(Duration::from_millis)
            .ok_or_else(invalid)
    }
}

struct Feedback {
    partitions: Arc<partition::Prepared>,
    columns: BTreeMap<Key, (String, ConnectorValueType)>,
    current: watch::Sender<TupleDomain<String>>,
    wait: Duration,
}

impl Feedback {
    fn update(&self, filter: &DynamicFilterSnapshot<Key>) {
        // An incomplete snapshot can already contain independent, usable
        // domains. Ignore only the slots that cannot be compared exactly.
        let predicate = filter.current_predicate();
        self.current.send_replace(predicate.transform_keys(|key| {
            let (name, ty) = self.columns.get(key)?;
            (predicate.domain_for(key)?.value_type() == *ty).then(|| name.clone())
        }));
    }
}

struct Source {
    feedback: Option<Feedback>,
    runtime: tokio::runtime::Handle,
    id: Id,
    files: Option<BoxStream<'static, Result<File, Error>>>,
    queue: Queue,
    settings: SplitSettings,
    rate: Option<Rate>,
    stop: FileCancellation,
    failure: Option<Error>,
    waiting: Option<Waker>,
}
impl Source {
    fn stop(&mut self) {
        self.stop.cancel();
        self.files = None;
        self.feedback = None;
        self.queue.clear();
        self.rate = None;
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
        while self.queue.has_space() {
            let Some(stream) = self.files.as_mut() else {
                break;
            };
            self.stop.check()?;
            // The split scheduler polls on a connector thread. Object listing
            // needs the owning FE reactor for both HTTP and request deadlines.
            let next = {
                let _entered = self.runtime.enter();
                stream.as_mut().poll_next(cx)
            };
            match next {
                Poll::Ready(Some(result)) => self.queue.push(result?)?,
                Poll::Ready(None) => self.files = None,
                Poll::Pending if self.queue.len() == 0 => return Poll::Pending,
                Poll::Pending => break,
            }
        }
        let mut count = max.min(self.queue.len());
        if count > 0
            && let Some(rate) = &mut self.rate
        {
            self.stop.check()?;
            let _entered = self.runtime.enter();
            count = std::task::ready!(rate.poll(cx, count));
        }
        let splits = self.queue.borrow(count, |file| {
            self.stop.check()?;
            if let (Some(feedback), Some(part)) = (&self.feedback, &file.partition)
                && !feedback
                    .partitions
                    .allows(part, &feedback.current.borrow())?
            {
                return Ok(None);
            }
            file.take(self.id, self.settings).map(Some)
        })?;
        Poll::Ready(Ok(ConnectorSplitBatch::new(splits, self.is_finished())))
    }
}
impl TypedConnectorSplitSource<Runtime> for Source {
    fn dynamic_filter_targets(&self) -> DynamicFilterTargets<Key> {
        let Some(feedback) = &self.feedback else {
            return DynamicFilterTargets::none();
        };
        DynamicFilterTargets {
            columns: feedback.columns.keys().cloned().collect(),
            wait: feedback.wait,
        }
    }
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
        filter: &DynamicFilterSnapshot<Key>,
    ) -> Poll<Result<ConnectorSplitBatch<Split>, Error>> {
        if let Some(feedback) = &self.feedback {
            feedback.update(filter);
        }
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
    fn profile_snapshot(&self) -> SplitSourceProfile {
        self.queue.profile
    }
    fn is_finished(&self) -> bool {
        self.files.is_none() && self.queue.len() == 0 && self.failure.is_none()
    }
    fn close(&mut self) -> Result<(), Error> {
        self.stop();
        self.failure = None;
        Ok(())
    }
}

impl Listing {
    pub(super) async fn acquire<'a>(
        &'a self,
        stop: &FileCancellation,
    ) -> Result<SemaphorePermit<'a>, Error> {
        stop.check()?;
        let permit = tokio::select! {
            permit = self.slots.acquire() => permit.map_err(|_| invalid())?,
            error = stop.ended() => return Err(error.into()),
        };
        stop.check()?;
        Ok(permit)
    }
}

// Supply exactly the final file path. The engine retains predicates that
// need other columns, including an OR with an ordinary data column.
fn path_matcher<'a>(
    filter: Option<&'a PathFilter>,
    request: &'a ConnectorRequestContext,
    stop: &FileCancellation,
) -> impl Fn(&str) -> Result<bool, Error> + 'a {
    let name = Hidden::Path.name();
    let none = filter.is_some_and(|f| f.summary.is_none());
    let domain = filter.and_then(|f| f.summary.domains()?.get(name));
    let predicate = filter.and_then(|f| f.predicate.as_ref()).map(|test| {
        let stop = stop.clone();
        (test, Arc::new(move || stop.is_cancelled()))
    });
    move |path| {
        if none {
            return Ok(false);
        }
        if domain.is_none() && predicate.is_none() {
            return Ok(true);
        }
        let value = ConnectorValue::Varchar(path.into());
        if let Some(domain) = domain {
            if domain.value_type() != value.value_type() {
                return Err(invalid());
            }
            if !domain.values().contains_value(&value)? {
                return Ok(false);
            }
        }
        if let Some((test, cancelled)) = &predicate {
            let values = BTreeMap::from([(name.to_owned(), Some(value))]);
            return test(&values, request.deadline(), cancelled.clone());
        }
        Ok(true)
    }
}

// Each active directory checks the snapshot only when its scan is polled
// again. A directory already yielded by the detail stream can still be
// waiting for a catalog slot when a new condition arrives.
#[derive(Clone)]
struct DirectoryFilter<'a> {
    prepared: &'a partition::Prepared,
    selected: &'a partition::Selected,
    current: watch::Receiver<TupleDomain<String>>,
}

#[derive(Clone)]
struct DirectoryScan<'a> {
    stop: &'a FileCancellation,
    filter: Option<DirectoryFilter<'a>>,
}

impl DirectoryScan<'_> {
    fn allows(&mut self) -> Result<bool, Error> {
        self.stop.check()?;
        let Some(filter) = &mut self.filter else {
            return Ok(true);
        };
        // A false result immediately ends this cursor. Between polls, every
        // subsequent check can therefore reuse the last successful result.
        let domain = filter.current.borrow_and_update();
        Ok(!domain.has_changed() || filter.prepared.allows(filter.selected, &domain)?)
    }
}

// Each cursor owns its partition identity. A slot covers an in-flight
// operation, never a file already handed to the split consumer.
fn directory<'a>(
    listing: &'a Listing,
    request: &'a ConnectorRequestContext,
    table: &'a Table,
    selected: Option<partition::Selected>,
    ignore_absent: bool,
    stop: &'a FileCancellation,
    filter: &'a watch::Receiver<TupleDomain<String>>,
) -> BoxStream<'a, Result<File, Error>> {
    Box::pin(async_stream::try_stream! {
        let filter = if let Some(part) = &selected {
            let mut current = filter.clone();
            current.mark_changed();
            Some(DirectoryFilter {
                prepared: table.partitions.as_deref().ok_or_else(invalid)?,
                selected: part,
                current,
            })
        } else {
            None
        };
        let mut active = DirectoryScan { stop, filter };
        if !active.allows()? {
            return;
        }
        let directory = match &selected {
            Some(p) => &p.directory,
            None => table.directory.as_ref().ok_or_else(invalid)?,
        };
        let splittable = selected.as_ref().map_or(table.splittable, |part|part.splittable);
        let source = table.source.as_ref().ok_or_else(invalid)?;
        let mut entries = match directory {
            Directory::Data(root) => {
                let _slot = listing.acquire(stop).await?;
                if !active.allows()? {
                    return;
                }
                listing::files(listing, request, source, root, table.recursive, ignore_absent, active.clone()).await?.entries
            }
            Directory::Symlink(root) => symlink::files(listing, request, source, root, active.clone()),
        };
        let matches_path = path_matcher(table.path_filter.as_ref(), request, stop);
        loop {
            let slot = listing.acquire(stop).await?;
            if !active.allows()? {
                break;
            }
            let entry = entries.next().await;
            drop(slot);
            let Some(entry) = entry else {break};
            let listing::Status { path, size, modified_ms } = entry?;
            if !active.allows()? {
                break;
            }
            if size > 0 && matches_path(&path)? {
                yield File { splittable, path, size, modified_ms, start: 0, partition: selected.clone() };
            }
        }
    })
}

type Cursor<'a> = BoxStream<'a, Result<File, Error>>;

fn directories<'a>(
    listing: &'a Listing,
    request: &'a ConnectorRequestContext,
    table: &'a Table,
    ignore_absent: bool,
    stop: &'a FileCancellation,
    filter: &'a watch::Receiver<TupleDomain<String>>,
) -> BoxStream<'a, Result<Cursor<'a>, Error>> {
    Box::pin(async_stream::try_stream! {
        if let Some(partitions) = &table.partitions {
            let mut selected = partitions.load(listing, request, stop, table, filter);
            while let Some(part) = selected.next().await {
                yield directory(listing, request, table, Some(part?), ignore_absent, stop, filter);
            }
        } else {
            yield directory(listing, request, table, None, ignore_absent, stop, filter);
        }
    })
}

fn files(
    listing: Arc<Listing>,
    request: ConnectorRequestContext,
    table: Table,
    ignore_absent: bool,
    stop: FileCancellation,
    filter: watch::Receiver<TupleDomain<String>>,
) -> Cursor<'static> {
    Box::pin(async_stream::try_stream! {
        // Keep one poll owner for both the pending metadata batch and the
        // open directories. Dropping the owner drops all requests and permits.
        let limit = listing.loaders.concurrency.min(listing.loaders.catalog_concurrency);
        let mut files = directories(&listing,&request,&table,ignore_absent,&stop,&filter)
            .try_flatten_unordered(limit);
        while let Some(file) = files.next().await {
            yield file?;
        }
    })
}

impl TypedConnectorSplitManager for Runtime {
    fn get_splits<'a>(
        &'a self,
        session: &'a ConnectorSession,
        table: &'a Table,
        assignments: &'a [Assignment<Key>],
        dynamic_filter_columns: &'a BTreeSet<Key>,
        _: &'a Constraint<Key>,
    ) -> BoxFuture<'a, Result<Box<dyn TypedConnectorSplitSource<Self>>, Error>> {
        Box::pin(async move {
            if table.metadata_kind.is_some() {
                return metadata::splits(table, self.request.as_ref().ok_or_else(invalid)?);
            }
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
            let (current, filter) = watch::channel(TupleDomain::all());
            let wait = listing.loaders.dynamic_filter_wait(session)?;
            let feedback = table.partitions.as_ref().and_then(|partitions| {
                let columns =
                    partitions.filter_columns(table.id, dynamic_filter_columns, assignments);
                (!columns.is_empty()).then(|| Feedback {
                    partitions: partitions.clone(),
                    columns,
                    current,
                    wait,
                })
            });
            Ok(Box::new(Source {
                feedback,
                settings: listing.loaders.splits.resolve(session)?,
                rate: listing.loaders.rate.map(Rate::new),
                runtime: listing.runtime.clone(),
                id: table.id,
                files: Some(files(
                    listing.clone(),
                    request.clone(),
                    table.clone(),
                    ignore_absent,
                    stop.clone(),
                    filter,
                )),
                queue: Queue::new(listing.loaders.outstanding, listing.loaders.buffer_bytes),
                stop,
                failure: None,
                waiting: None,
            }) as Box<dyn TypedConnectorSplitSource<Self>>)
        })
    }
}

#[cfg(test)]
mod tests;
