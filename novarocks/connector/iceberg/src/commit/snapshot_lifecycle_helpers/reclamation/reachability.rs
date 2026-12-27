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

//! Collect candidates from expired roots, then subtract references encountered
//! in live manifests. Live content is never retained as a second file set.

mod objects;

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use novarocks_connector_api::connector::{ConnectorOperationControl, ConnectorRequestContext};
use novarocks_connector_types::{ConnectorError, ConnectorErrorKind};

pub(crate) use self::objects::ObjectKey;
use self::objects::{Candidate, Candidates, Category, Paths};
use super::iceberg_error;
use crate::iceberg::io::FileIO;
use crate::iceberg::spec::{
    DataFileFormat, FormatVersion, ManifestContentType, ManifestList, TableMetadata,
};
use crate::manifest::parse_manifest_checked;
use crate::read_snapshot::manifest_jobs::{
    JobCustody, MIN_PARALLEL_MANIFESTS, ManifestJobs, run_each, until_interrupted,
};
use crate::resources::IcebergCatalogRuntime;

#[derive(Default)]
pub(super) struct FileRoots {
    pub snapshots: BTreeMap<i64, (String, FormatVersion)>,
    pub statistics: BTreeSet<String>,
}

impl FileRoots {
    pub(super) fn from_metadata(metadata: &TableMetadata) -> Self {
        let version = metadata.format_version();
        Self {
            snapshots: metadata
                .snapshots()
                .map(|snapshot| {
                    (
                        snapshot.snapshot_id(),
                        (snapshot.manifest_list().to_owned(), version),
                    )
                })
                .collect(),
            statistics: metadata
                .statistics_iter()
                .map(|file| file.statistics_path.clone())
                .chain(
                    metadata
                        .partition_statistics_iter()
                        .map(|file| file.statistics_path.clone()),
                )
                .collect(),
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub(crate) enum FormatHint {
    Puffin,
    MayBeData,
}

#[derive(Debug, Default)]
pub(super) struct ExpiredFiles {
    pub content: Vec<String>,
    pub manifests: Vec<String>,
    pub manifest_lists: Vec<String>,
    pub statistics: Vec<String>,
}

#[derive(Default)]
pub(super) struct ReadProgress {
    pub list_reads: usize,
    pub manifest_reads: usize,
    pub live_manifests_skipped: usize,
    pub unprocessed: usize,
    pub first_failure: Option<(&'static str, ConnectorError)>,
}

impl ReadProgress {
    fn unresolved(&mut self, phase: &'static str, error: ConnectorError) {
        self.unprocessed += 1;
        self.first_failure.get_or_insert((phase, error));
    }

    fn removed_read_failed(&mut self, phase: &'static str, error: ConnectorError) {
        if error.kind() != ConnectorErrorKind::NotFound {
            self.unresolved(phase, error);
        }
    }
}

#[cfg(test)]
pub(super) type DecodeProbe = Arc<dyn Fn(&str) -> Box<dyn Send> + Send + Sync>;

pub(super) struct ReadJobs<'a> {
    runtime: &'a IcebergCatalogRuntime,
    slots: Option<&'a ManifestJobs>,
    context: &'a ConnectorRequestContext,
    io: &'a FileIO,
    #[cfg(test)]
    pub(super) probe: Option<DecodeProbe>,
}

struct Source<D> {
    uri: String,
    detail: D,
}
type Keyed<D> = (ObjectKey, Source<D>);
type Sources<D> = BTreeMap<ObjectKey, Source<D>>;

fn remember<D>(sources: &mut Sources<D>, key: ObjectKey, source: Source<D>) {
    use std::collections::btree_map::Entry;
    match sources.entry(key) {
        Entry::Vacant(entry) => {
            entry.insert(source);
        }
        Entry::Occupied(mut entry) => {
            if source.uri < entry.get().uri {
                entry.insert(source);
            }
        }
    }
}

#[derive(Clone, Copy)]
struct List {
    live: bool,
    version: FormatVersion,
}

#[derive(Default)]
struct Work {
    protected: BTreeSet<ObjectKey>,
    pending: Candidates,
    lists: Paths,
    manifests: Paths,
    live: Sources<ManifestContentType>,
    removed: Sources<ManifestContentType>,
}

impl Work {
    fn roots(
        &mut self,
        live: FileRoots,
        removed: impl IntoIterator<Item = (i64, String, FormatVersion)>,
        statistics: impl IntoIterator<Item = (String, FormatHint)>,
        progress: &mut ReadProgress,
    ) -> Result<Sources<List>, ConnectorError> {
        let mut lists = Sources::new();
        for path in live.statistics {
            self.protected.insert(ObjectKey::parse(&path)?);
        }
        let mut live_ids = BTreeSet::new();
        for (id, (uri, version)) in live.snapshots {
            live_ids.insert(id);
            let key = ObjectKey::parse(&uri)?;
            self.protected.insert(key.clone());
            remember(
                &mut lists,
                key,
                Source {
                    uri,
                    detail: List {
                        live: true,
                        version,
                    },
                },
            );
        }
        for (id, uri, version) in removed {
            if live_ids.contains(&id) {
                continue;
            }
            match ObjectKey::parse(&uri) {
                Ok(key) if self.protected.contains(&key) => {}
                Ok(key) => remember(
                    &mut lists,
                    key,
                    Source {
                        uri,
                        detail: List {
                            live: false,
                            version,
                        },
                    },
                ),
                Err(error) => progress.unresolved("expired list address", error),
            }
        }
        for (uri, format) in statistics {
            match ObjectKey::parse(&uri) {
                Ok(key) if self.protected.contains(&key) => {}
                Ok(key) => Candidate {
                    uri,
                    category: Category::Statistics,
                    format,
                }
                .merge(&mut self.pending, key),
                Err(error) => progress.unresolved("expired statistics address", error),
            }
        }
        if self.pending.is_empty() && lists.values().all(|source| source.detail.live) {
            lists.clear();
        }
        Ok(lists)
    }

    fn add_list(
        &mut self,
        key: &ObjectKey,
        source: &Source<List>,
        result: Result<Descriptors, ConnectorError>,
        progress: &mut ReadProgress,
    ) -> Result<(), ConnectorError> {
        if source.detail.live {
            for descriptor in result? {
                let (key, file) = descriptor?;
                if self
                    .live
                    .get(&key)
                    .is_some_and(|other| other.detail != file.detail)
                {
                    return Err(ConnectorError::new(
                        ConnectorErrorKind::CorruptData,
                        "Live Iceberg manifest has conflicting content types",
                    ));
                }
                self.protected.insert(key.clone());
                remember(&mut self.live, key, file);
            }
        } else {
            match result {
                Err(error) => progress.removed_read_failed("expired list", error),
                Ok(descriptors) => {
                    self.lists.insert(key.clone(), source.uri.clone());
                    for descriptor in descriptors {
                        match descriptor {
                            Ok((key, file)) => remember(&mut self.removed, key, file),
                            Err(error) => progress.unresolved("expired manifest address", error),
                        }
                    }
                }
            }
        }
        Ok(())
    }
}

type Descriptors = Vec<Result<Keyed<ManifestContentType>, ConnectorError>>;

fn decode_list(list: List, bytes: &[u8]) -> Result<Descriptors, ConnectorError> {
    let list = ManifestList::parse_with_version(bytes, list.version).map_err(iceberg_error)?;
    Ok(list
        .consume_entries()
        .into_iter()
        .map(|descriptor| {
            let uri = descriptor.manifest_path;
            Ok((
                ObjectKey::parse(&uri)?,
                Source {
                    uri,
                    detail: descriptor.content,
                },
            ))
        })
        .collect())
}

type Entries = Vec<Result<(ObjectKey, Candidate), ConnectorError>>;

fn decode_expired(_: ManifestContentType, bytes: &[u8]) -> Result<Entries, ConnectorError> {
    let manifest = parse_manifest_checked(bytes).map_err(iceberg_error)?;
    Ok(manifest
        .entries()
        .iter()
        .filter(|entry| entry.is_alive())
        .map(|entry| {
            let key = ObjectKey::parse(entry.file_path())?;
            let format = match entry.file_format() {
                DataFileFormat::Puffin => FormatHint::Puffin,
                _ => FormatHint::MayBeData,
            };
            Ok((
                key,
                Candidate {
                    uri: entry.file_path().to_owned(),
                    category: Category::Content,
                    format,
                },
            ))
        })
        .collect())
}

#[derive(Default)]
struct Matches {
    keys: BTreeSet<ObjectKey>,
    failure: Option<ConnectorError>,
}

fn find_matches(bytes: &[u8], targets: &BTreeSet<ObjectKey>) -> Result<Matches, ConnectorError> {
    let manifest = parse_manifest_checked(bytes).map_err(iceberg_error)?;
    let mut hits = Matches::default();
    for entry in manifest.entries().iter().filter(|entry| entry.is_alive()) {
        match ObjectKey::parse(entry.file_path()) {
            Ok(key) if targets.contains(&key) => {
                hits.keys.insert(key);
            }
            Ok(_) => {}
            Err(error) => {
                hits.failure.get_or_insert(error);
            }
        }
    }
    Ok(hits)
}

impl<'a> ReadJobs<'a> {
    pub(super) fn new(
        runtime: &'a IcebergCatalogRuntime,
        slots: Option<&'a ManifestJobs>,
        context: &'a ConnectorRequestContext,
        io: &'a FileIO,
    ) -> Self {
        Self {
            runtime,
            slots,
            context,
            io,
            #[cfg(test)]
            probe: None,
        }
    }

    pub(super) async fn expired_files(
        &self,
        live: FileRoots,
        removed: impl IntoIterator<Item = (i64, String, FormatVersion)>,
        statistics: impl IntoIterator<Item = (String, FormatHint)>,
        progress: &mut ReadProgress,
    ) -> Result<ExpiredFiles, ConnectorError> {
        self.context.check_active()?;
        let mut work = Work::default();
        let lists = work.roots(live, removed, statistics, progress)?;
        if lists.is_empty() {
            self.context.check_active()?;
            return Ok(ExpiredFiles::collect(
                work.pending,
                work.manifests,
                work.lists,
            ));
        }

        self.read_lists(&mut work, lists, progress).await?;
        work.lists.retain(|key, _| !work.protected.contains(key));
        work.removed.retain(|key, _| !work.protected.contains(key));
        self.read_expired(&mut work, progress).await?;
        work.pending.retain(|key, _| !work.protected.contains(key));

        let (deletes, data): (Vec<_>, Vec<_>) = work
            .live
            .into_iter()
            .partition(|(_, file)| file.detail == ManifestContentType::Deletes);
        if self
            .subtract_live(
                ManifestContentType::Deletes,
                deletes,
                &mut work.pending,
                progress,
            )
            .await?
        {
            self.subtract_live(ManifestContentType::Data, data, &mut work.pending, progress)
                .await?;
        }
        self.context.check_active()?;
        Ok(ExpiredFiles::collect(
            work.pending,
            work.manifests,
            work.lists,
        ))
    }

    async fn read_lists(
        &self,
        work: &mut Work,
        lists: Sources<List>,
        progress: &mut ReadProgress,
    ) -> Result<(), ConnectorError> {
        let mut fatal = None;
        let stage = self
            .read_each(
                lists.into_iter().collect(),
                decode_list,
                |key, source, result| {
                    if let Err(error) = work.add_list(key, source, result, progress) {
                        fatal.get_or_insert(error);
                    }
                    fatal.is_none()
                },
            )
            .await;
        stage.finish(&mut progress.list_reads)?;
        match fatal {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }

    async fn read_expired(
        &self,
        work: &mut Work,
        progress: &mut ReadProgress,
    ) -> Result<(), ConnectorError> {
        let sources = std::mem::take(&mut work.removed).into_iter().collect();
        self.read_each(sources, decode_expired, |key, source, result| {
            match result {
                Err(error) => progress.removed_read_failed("expired manifest", error),
                Ok(entries) => {
                    work.manifests.insert(key.clone(), source.uri.clone());
                    for entry in entries {
                        match entry {
                            Ok((key, candidate)) => candidate.merge(&mut work.pending, key),
                            Err(error) => progress.unresolved("expired content address", error),
                        }
                    }
                }
            }
            true
        })
        .await
        .finish(&mut progress.manifest_reads)
    }

    /// The statement owns the shrinking set. Workers share only the keys
    /// that could still be protected by this kind of manifest.
    async fn subtract_live(
        &self,
        kind: ManifestContentType,
        sources: Vec<Keyed<ManifestContentType>>,
        pending: &mut Candidates,
        progress: &mut ReadProgress,
    ) -> Result<bool, ConnectorError> {
        self.context.check_active()?;
        if sources.is_empty() {
            return Ok(true);
        }
        let data = kind == ManifestContentType::Data;
        let total = sources.len();
        let targets = Arc::new(
            pending
                .iter()
                .filter(|(_, candidate)| !data || candidate.format == FormatHint::MayBeData)
                .map(|(key, _)| key.clone())
                .collect::<BTreeSet<_>>(),
        );
        let mut remaining = targets.len();
        if remaining == 0 {
            progress.live_manifests_skipped += total;
            return Ok(true);
        }
        let mut failed = false;
        let mut pruned = false;
        let mut delivered = 0;
        self.read_each(
            sources,
            move |_, bytes| find_matches(bytes, &targets),
            |_, _, result| {
                delivered += 1;
                let failure = match result {
                    Err(error) => Some(error),
                    Ok(hits) => {
                        for key in hits.keys {
                            if pending.remove(&key).is_some() {
                                remaining -= 1;
                            }
                        }
                        hits.failure
                    }
                };
                if let Some(error) = failure {
                    failed = true;
                    let phase = if data {
                        "live data manifest"
                    } else {
                        "live delete manifest"
                    };
                    progress.first_failure.get_or_insert((phase, error));
                }
                if !failed && remaining == 0 {
                    pruned = true;
                }
                !failed && !pruned
            },
        )
        .await
        .finish(&mut progress.manifest_reads)?;
        if pruned {
            progress.live_manifests_skipped += total - delivered;
        }
        if failed {
            // A complete delete pass already excluded every possible live
            // vector for standalone Puffin statistics.
            let before = pending.len();
            pending.retain(|_, candidate| {
                data && candidate.category == Category::Statistics
                    && candidate.format == FormatHint::Puffin
            });
            progress.unprocessed += before - pending.len();
        }
        Ok(!failed)
    }

    async fn read_each<D, T>(
        &self,
        sources: Vec<Keyed<D>>,
        decode: impl Fn(D, &[u8]) -> Result<T, ConnectorError> + Clone + Send + 'static,
        mut consume: impl FnMut(&ObjectKey, &Source<D>, Result<T, ConnectorError>) -> bool,
    ) -> Stage
    where
        D: Copy + Send + Sync + 'static,
        T: Send + 'static,
    {
        let reads = Arc::new(AtomicUsize::new(0));
        let slots = self
            .slots
            .filter(|_| sources.len() >= MIN_PARALLEL_MANIFESTS);
        let jobs = (0..sources.len()).map(|index| {
            let source = &sources[index].1;
            let io = self.io.clone();
            let context = self.context.clone();
            let uri = source.uri.clone();
            let detail = source.detail;
            let decode = decode.clone();
            let reads = Arc::clone(&reads);
            #[cfg(test)]
            let probe = self.probe.clone();
            move |custody: JobCustody| async move {
                let input = io.new_input(&uri).map_err(iceberg_error)?;
                let bytes = until_interrupted(&context, async {
                    reads.fetch_add(1, Ordering::Relaxed);
                    input.read().await
                })
                .await?
                .map_err(iceberg_error)?;
                custody
                    .convert(move || -> Result<_, ConnectorError> {
                        #[cfg(test)]
                        let guard = probe.map(|observe| observe(&uri));
                        Ok(Decoded {
                            value: decode(detail, &bytes)?,
                            #[cfg(test)]
                            _guard: guard,
                        })
                    })
                    .await
            }
        });
        let mut interrupted = None;
        let lost = run_each(self.runtime, slots, self.context, jobs, |index, result| {
            let (key, source) = &sources[index];
            match result {
                Ok(decoded) => consume(key, source, Ok(decoded.value)),
                Err(error)
                    if matches!(
                        error.kind(),
                        ConnectorErrorKind::Cancelled
                            | ConnectorErrorKind::Interrupted
                            | ConnectorErrorKind::DeadlineExceeded
                    ) =>
                {
                    interrupted.get_or_insert(error);
                    false
                }
                Err(error) => consume(key, source, Err(error)),
            }
        })
        .await;
        Stage {
            reads: reads.load(Ordering::Relaxed),
            fatal: self.context.check_active().err().or(interrupted).or(lost),
        }
    }
}

struct Decoded<T> {
    value: T,
    #[cfg(test)]
    _guard: Option<Box<dyn Send>>,
}

struct Stage {
    reads: usize,
    fatal: Option<ConnectorError>,
}

impl Stage {
    fn finish(self, count: &mut usize) -> Result<(), ConnectorError> {
        *count += self.reads;
        match self.fatal {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }
}
