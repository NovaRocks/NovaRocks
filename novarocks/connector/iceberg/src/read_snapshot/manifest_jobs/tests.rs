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

//! How parallel manifest reads share slots, end, and keep the serial result.

use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use novarocks_connector_types::TupleDomain;
use novarocks_resource_api::stop::StopSource;
use serde::{Deserialize, Serialize};
use tokio::sync::Notify;

use super::super::manifest_scan_pruning_tests::{MetadataBackingProbe, MetadataProbePort};
use super::super::tests::{file, table, write_descriptor_references};
use super::super::{
    CONFLICTING_MANIFEST_REFERENCE, ObservationSource, build_read_snapshot_at_from, read_domain_at,
    scan_candidates,
};
use super::*;
use crate::iceberg::io::{
    FileIO, FileIOBuilder, FileMetadata, FileRead, FileWrite, InputFile, OutputFile, Storage,
    StorageConfig, StorageFactory,
};
use crate::iceberg::spec::{DataFile, DataFileFormat};
use crate::iceberg::{Error, ErrorKind, Result as IcebergResult};
use crate::manifest::scan_pruning::PartitionProjections;
use crate::read_model::{IcebergReadFile, IcebergReadSnapshot};

/// Counts object reads and holds the ones a test asked to hold.
#[derive(Debug)]
pub(crate) struct ReadProbe {
    original: FileIO,
    held: Mutex<HashMap<String, Arc<Semaphore>>>,
    failing: Mutex<Vec<String>>,
    reads: Mutex<Vec<String>>,
    active: AtomicUsize,
    pub(crate) peak: AtomicUsize,
    pub(crate) finished: AtomicUsize,
    changed: Notify,
}

/// Also ends the count of a read that was dropped before it finished.
struct ActiveRead<'a>(&'a ReadProbe);

impl Drop for ActiveRead<'_> {
    fn drop(&mut self) {
        self.0.active.fetch_sub(1, Ordering::SeqCst);
        self.0.changed.notify_waiters();
    }
}

impl ReadProbe {
    async fn read(&self, path: &str) -> IcebergResult<Bytes> {
        self.reads.lock().unwrap().push(path.to_owned());
        if !path.contains("/manifest-") {
            self.check_read(path)?;
            return self.original.new_input(path)?.read().await;
        }
        let active = self.active.fetch_add(1, Ordering::SeqCst) + 1;
        self.peak.fetch_max(active, Ordering::SeqCst);
        let _active = ActiveRead(self);
        self.changed.notify_waiters();
        let held = self.held.lock().unwrap().get(path).cloned();
        if let Some(held) = held {
            held.acquire().await.unwrap().forget();
        }
        self.check_read(path)?;
        let bytes = self.original.new_input(path)?.read().await?;
        self.finished.fetch_add(1, Ordering::SeqCst);
        Ok(bytes)
    }

    fn check_read(&self, path: &str) -> IcebergResult<()> {
        if self
            .failing
            .lock()
            .unwrap()
            .iter()
            .any(|failing| failing == path)
        {
            return Err(Error::new(ErrorKind::Unexpected, format!("{path} is gone")));
        }
        Ok(())
    }

    pub(crate) fn hold(&self, manifests: std::ops::Range<usize>) {
        *self.held.lock().unwrap() = manifests
            .map(|index| (manifest_path(index), Arc::new(Semaphore::new(0))))
            .collect();
    }

    pub(crate) fn release(&self, manifest: usize) {
        self.held.lock().unwrap()[&manifest_path(manifest)].add_permits(1);
    }

    pub(crate) fn fail(&self, manifest: usize) {
        self.fail_path(&manifest_path(manifest));
    }

    pub(crate) fn fail_path(&self, path: &str) {
        self.failing.lock().unwrap().push(path.to_owned());
    }

    pub(crate) fn reads(&self) -> Vec<String> {
        self.reads.lock().unwrap().clone()
    }

    /// Only manifest bodies hold slots. Lists are visible in the I/O log.
    pub(crate) fn started(&self) -> usize {
        self.reads
            .lock()
            .unwrap()
            .iter()
            .filter(|path| path.contains("/manifest-"))
            .count()
    }

    pub(crate) fn active(&self) -> usize {
        self.active.load(Ordering::SeqCst)
    }

    pub(crate) async fn until(&self, reached: impl Fn(&Self) -> bool) {
        loop {
            let changed = self.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            if reached(self) {
                return;
            }
            changed.await;
        }
    }
}

pub(crate) fn manifest_path(index: usize) -> String {
    format!("memory:///manifest-{index}.avro")
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct ProbeStorage {
    #[serde(skip)]
    probe: Option<Arc<ReadProbe>>,
}

impl ProbeStorage {
    fn probe(&self) -> &ReadProbe {
        self.probe.as_deref().expect("initialized read probe")
    }
}

#[async_trait]
#[typetag::serde(name = "ManifestReadProbeStorage")]
impl Storage for ProbeStorage {
    async fn exists(&self, path: &str) -> IcebergResult<bool> {
        self.probe().original.new_input(path)?.exists().await
    }
    async fn metadata(&self, path: &str) -> IcebergResult<FileMetadata> {
        self.probe().original.new_input(path)?.metadata().await
    }
    async fn read(&self, path: &str) -> IcebergResult<Bytes> {
        self.probe().read(path).await
    }
    async fn reader(&self, path: &str) -> IcebergResult<Box<dyn FileRead>> {
        self.probe().original.new_input(path)?.reader().await
    }
    async fn write(&self, path: &str, bytes: Bytes) -> IcebergResult<()> {
        self.probe().original.new_output(path)?.write(bytes).await
    }
    async fn writer(&self, path: &str) -> IcebergResult<Box<dyn FileWrite>> {
        self.probe().original.new_output(path)?.writer().await
    }
    async fn delete(&self, path: &str) -> IcebergResult<()> {
        self.probe().original.delete(path).await
    }
    async fn delete_prefix(&self, path: &str) -> IcebergResult<()> {
        self.probe().original.delete_prefix(path).await
    }
    async fn delete_stream(
        &self,
        paths: futures::stream::BoxStream<'static, String>,
    ) -> IcebergResult<()> {
        self.probe().original.delete_stream(paths).await
    }
    fn new_input(&self, path: &str) -> IcebergResult<InputFile> {
        Ok(InputFile::new(Arc::new(self.clone()), path.to_owned()))
    }
    fn new_output(&self, path: &str) -> IcebergResult<OutputFile> {
        Ok(OutputFile::new(Arc::new(self.clone()), path.to_owned()))
    }
}

#[derive(Debug, Serialize, Deserialize)]
struct ProbeFactory {
    #[serde(skip)]
    probe: Option<Arc<ReadProbe>>,
}

#[typetag::serde(name = "ManifestReadProbeFactory")]
impl StorageFactory for ProbeFactory {
    fn build(&self, _: &StorageConfig) -> IcebergResult<Arc<dyn Storage>> {
        Ok(Arc::new(ProbeStorage {
            probe: self.probe.clone(),
        }))
    }
}

pub(crate) fn probed(original: &Table) -> (Table, Arc<ReadProbe>) {
    let probe = Arc::new(ReadProbe {
        original: original.file_io().clone(),
        held: Mutex::default(),
        failing: Mutex::default(),
        reads: Mutex::default(),
        active: AtomicUsize::new(0),
        peak: AtomicUsize::new(0),
        finished: AtomicUsize::new(0),
        changed: Notify::new(),
    });
    let table = Table::builder()
        .runtime(crate::iceberg::Runtime::try_current().expect("test runtime"))
        .file_io(
            FileIOBuilder::new(Arc::new(ProbeFactory {
                probe: Some(Arc::clone(&probe)),
            }))
            .build(),
        )
        .metadata(original.metadata().clone())
        .identifier(original.identifier().clone())
        .disable_cache()
        .build()
        .unwrap();
    (table, probe)
}

pub(crate) fn data(path: &str) -> DataFile {
    file(path, DataContentType::Data, Struct::empty())
        .build()
        .unwrap()
}

/// One data file per manifest.
pub(crate) async fn data_manifests(count: usize) -> (Table, Arc<ReadProbe>) {
    let manifests = (0..count)
        .map(|index| vec![(data(&format!("data-{index}")), 5)])
        .collect();
    probed(&table(manifests, None, false).await)
}

pub(crate) fn jobs(concurrency: usize) -> ManifestJobs {
    ManifestJobs::new(
        IcebergCatalogRuntime::new(tokio::runtime::Handle::current()),
        concurrency,
    )
}

pub(crate) fn request(stop: &StopSource) -> ConnectorRequestContext {
    ConnectorRequestContext::try_new(
        Instant::now() + Duration::from_secs(30),
        stop.view(),
        novarocks_connector_types::testkit::statement_operation_identity(),
    )
    .unwrap()
}

#[tokio::test]
async fn a_consumer_can_continue_after_a_failure_then_stop_and_receive_the_last_result() {
    let slots = jobs(2);
    let stop = StopSource::new();
    let context = request(&stop);
    let release = Arc::new(Notify::new());
    let work = (0..4).map(|position| {
        let release = Arc::clone(&release);
        let context = context.clone();
        move |custody: JobCustody| {
            // Even when slots return before delivery, at most two results
            // can be outstanding. Job 3 must never start.
            drop(custody);
            assert!(position < 3);
            async move {
                match position {
                    0 => until_interrupted(&context, release.notified()).await?,
                    1 => return Err(ConnectorError::new(ConnectorErrorKind::NotFound, "missing")),
                    _ => {}
                }
                Ok(manifest_path(position))
            }
        }
    });
    let mut delivered = Vec::new();
    let lost = run_each(
        &slots.runtime,
        Some(&slots),
        &context,
        work,
        |position, result| {
            delivered.push((position, result.map_err(|error| error.kind())));
            if position == 2 {
                release.notify_one();
                return false;
            }
            true
        },
    )
    .await;
    assert!(lost.is_none());
    assert_eq!(
        delivered,
        [
            (1, Err(ConnectorErrorKind::NotFound)),
            (2, Ok(manifest_path(2))),
            (0, Ok(manifest_path(0))),
        ]
    );
    assert_eq!(slots.slots.available_permits(), 2);
}

#[tokio::test]
async fn without_slots_each_result_is_delivered_before_starting_the_next_job() {
    let runtime = IcebergCatalogRuntime::new(tokio::runtime::Handle::current());
    let stop = StopSource::new();
    let context = request(&stop);
    let started = AtomicUsize::new(0);
    let work = (0..3).map(|position| {
        let started = &started;
        move |custody: JobCustody| {
            assert_eq!(started.fetch_add(1, Ordering::SeqCst), position);
            async move {
                custody
                    .convert(move || Ok::<_, ConnectorError>(position))
                    .await
            }
        }
    });
    let mut delivered = 0;
    let lost = run_each(&runtime, None, &context, work, |position, result| {
        assert_eq!(position, delivered);
        assert_eq!(started.load(Ordering::SeqCst), delivered + 1);
        assert_eq!(result.unwrap(), position);
        delivered += 1;
        true
    })
    .await;
    assert!(lost.is_none());
    assert_eq!(delivered, 3);
}

async fn observe(
    table: &Table,
    context: &ConnectorRequestContext,
    jobs: Option<&ManifestJobs>,
) -> Result<IcebergReadSnapshot, ConnectorError> {
    build_read_snapshot_at_from(table, 77, ObservationSource::Request { context, jobs }).await
}

/// Let every ready task run. Tests that call this use one runtime thread.
pub(crate) async fn settle() {
    for _ in 0..64 {
        tokio::task::yield_now().await;
    }
}

fn assert_same_files(actual: &[IcebergReadFile], expected: &[IcebergReadFile]) {
    let deletes = |file: &IcebergReadFile| {
        file.logical_delete_set()
            .members()
            .map(|member| format!("{member:?}"))
            .collect::<Vec<_>>()
    };
    let column_stats = |file: &IcebergReadFile| {
        file.column_stats
            .iter()
            .flatten()
            .map(|(column, stats)| (column.clone(), format!("{stats:?}")))
            .collect::<BTreeMap<_, _>>()
    };
    assert_eq!(actual.len(), expected.len());
    for (actual, expected) in actual.iter().zip(expected) {
        assert_eq!(actual.path, expected.path);
        assert_eq!(actual.size, expected.size);
        assert_eq!(actual.record_count, expected.record_count);
        assert_eq!(column_stats(actual), column_stats(expected));
        assert_eq!(actual.partition_spec_id, expected.partition_spec_id);
        assert_eq!(actual.partition_key, expected.partition_key);
        assert_eq!(actual.partition_values, expected.partition_values);
        assert_eq!(actual.manifest_path, expected.manifest_path);
        assert_eq!(actual.first_row_id, expected.first_row_id);
        assert_eq!(actual.data_sequence_number, expected.data_sequence_number);
        assert_eq!(deletes(actual), deletes(expected), "{}", actual.path);
    }
}

/// Four data manifests around two delete manifests, and an old equality delete
/// that applies to only one of the files.
pub(crate) async fn table_with_deletes() -> (Table, Arc<ReadProbe>) {
    let mut counted = file("counted", DataContentType::Data, Struct::empty());
    counted.value_counts(HashMap::from([(1, 10)]));
    counted.null_value_counts(HashMap::from([(1, 3)]));
    let vector = file(
        "vector.puffin",
        DataContentType::PositionDeletes,
        Struct::empty(),
    )
    .file_format(DataFileFormat::Puffin)
    .record_count(2)
    .referenced_data_file(Some("deleted".to_owned()))
    .content_offset(Some(4))
    .content_size_in_bytes(Some(32))
    .build()
    .unwrap();
    let equality = file(
        "equality.parquet",
        DataContentType::EqualityDeletes,
        Struct::empty(),
    )
    .equality_ids(Some(vec![1]))
    .build()
    .unwrap();
    let manifests = vec![
        vec![(data("old"), 2), (data("second-in-manifest"), 5)],
        vec![(vector, 5)],
        vec![(data("deleted"), 5)],
        vec![(counted.build().unwrap(), 5)],
        vec![(equality, 4)],
        vec![(data("last"), 5)],
    ];
    probed(&table(manifests, None, false).await)
}

#[tokio::test]
async fn completion_order_does_not_change_the_observation() {
    let (table, probe) = table_with_deletes().await;
    let stop = StopSource::new();
    let context = request(&stop);
    let serial = observe(&table, &context, None).await.unwrap();
    assert_eq!(probe.peak.load(Ordering::SeqCst), 1);
    assert_eq!(serial.files[0].logical_delete_set().member_count(), 1);
    assert_eq!(serial.files[1].logical_delete_set().member_count(), 0);
    assert_eq!(serial.files[2].logical_delete_set().member_count(), 1);

    probe.hold(0..6);
    let before = probe.finished.load(Ordering::SeqCst);
    let jobs = jobs(6);
    let (parallel, ()) = tokio::join!(observe(&table, &context, Some(&jobs)), async {
        probe.until(|probe| probe.active() == 6).await;
        for (done, manifest) in (0..6).rev().enumerate() {
            probe.release(manifest);
            probe
                .until(|probe| probe.finished.load(Ordering::SeqCst) == before + done + 1)
                .await;
        }
    });
    assert_same_files(&parallel.unwrap().files, &serial.files);
}

#[tokio::test]
async fn statements_share_the_slots_of_one_generation() {
    let (table, probe) = data_manifests(5).await;
    probe.hold(0..5);
    let stop = StopSource::new();
    let context = request(&stop);
    let jobs = jobs(3);
    let (first, second, ()) = tokio::join!(
        observe(&table, &context, Some(&jobs)),
        observe(&table, &context, Some(&jobs)),
        async {
            probe.until(|probe| probe.active() == 3).await;
            settle().await;
            assert_eq!(probe.started(), 3);
            for manifest in 0..5 {
                probe.release(manifest);
                probe.release(manifest);
            }
        }
    );
    assert_eq!(first.unwrap().files.len(), 5);
    assert_eq!(second.unwrap().files.len(), 5);
    assert_eq!(probe.peak.load(Ordering::SeqCst), 3);
    assert_eq!(jobs.slots.available_permits(), 3);
}

#[tokio::test]
async fn the_earliest_failure_is_returned_after_running_reads_end() {
    let (table, probe) = data_manifests(6).await;
    let stop = StopSource::new();
    let context = request(&stop);
    probe.fail(1);
    probe.fail(3);
    let serial = observe(&table, &context, None).await.unwrap_err();
    assert!(serial.message().contains("manifest-1"), "{serial:?}");

    probe.reads.lock().unwrap().clear();
    probe.hold(0..6);
    let jobs = jobs(4);
    let returned = AtomicUsize::new(0);
    let (parallel, ()) = tokio::join!(
        async {
            let result = observe(&table, &context, Some(&jobs)).await;
            returned.store(1, Ordering::SeqCst);
            result
        },
        async {
            probe.until(|probe| probe.active() == 4).await;
            probe.release(3);
            probe.until(|probe| probe.active() == 3).await;
            settle().await;
            assert_eq!(probe.started(), 4, "a failure starts no further read");
            probe.release(1);
            probe.until(|probe| probe.active() == 2).await;
            settle().await;
            assert_eq!(returned.load(Ordering::SeqCst), 0);
            probe.release(0);
            probe.release(2);
        }
    );
    let parallel = parallel.unwrap_err();
    assert_eq!(parallel.kind(), serial.kind());
    assert_eq!(parallel.message(), serial.message());
    assert_eq!(probe.started(), 4);
    assert_eq!(jobs.slots.available_permits(), 4);
}

#[tokio::test]
async fn a_stop_ends_running_reads_and_waiting_claims() {
    let (table, probe) = data_manifests(6).await;
    probe.hold(0..6);
    let jobs = jobs(2);

    let stop = StopSource::new();
    let context = request(&stop);
    let (result, ()) = tokio::join!(observe(&table, &context, Some(&jobs)), async {
        probe.until(|probe| probe.active() == 2).await;
        stop.request_stop();
    });
    assert_eq!(result.unwrap_err().kind(), ConnectorErrorKind::Cancelled);
    assert_eq!(probe.active(), 0);
    assert_eq!(jobs.slots.available_permits(), 2);

    // Every slot belongs to another statement.
    let _taken = jobs.slots.acquire_many(2).await.unwrap();
    let started = probe.started();
    let stop = StopSource::new();
    let context = request(&stop);
    let (result, ()) = tokio::join!(observe(&table, &context, Some(&jobs)), async {
        settle().await;
        stop.request_stop();
    });
    assert_eq!(result.unwrap_err().kind(), ConnectorErrorKind::Cancelled);

    let stop = StopSource::new();
    let context = ConnectorRequestContext::try_new(
        Instant::now() + Duration::from_millis(50),
        stop.view(),
        novarocks_connector_types::testkit::statement_operation_identity(),
    )
    .unwrap();
    let late = observe(&table, &context, Some(&jobs)).await.unwrap_err();
    assert_eq!(late.kind(), context.check_active().unwrap_err().kind());
    assert_eq!(probe.started(), started);
}

#[test]
fn a_dropped_observation_keeps_its_slots_until_decoding_ends() {
    // The only blocking thread is busy, so every decode stays queued.
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .max_blocking_threads(1)
        .build()
        .unwrap();
    runtime.block_on(async {
        let (table, probe) = data_manifests(4).await;
        let (release, busy) = std::sync::mpsc::channel::<()>();
        let blocker = tokio::task::spawn_blocking(move || busy.recv().unwrap());
        let stop = StopSource::new();
        let context = request(&stop);
        let jobs = jobs(4);
        tokio::select! {
            _ = observe(&table, &context, Some(&jobs)) => panic!("no manifest was decoded"),
            () = async {
                probe
                    .until(|probe| {
                        probe.finished.load(Ordering::SeqCst) == 4 && probe.active() == 0
                    })
                    .await;
            } => {}
        }
        settle().await;
        assert_eq!(jobs.slots.available_permits(), 0);

        release.send(()).unwrap();
        blocker.await.unwrap();
        let _all = jobs.slots.acquire_many(4).await.unwrap();
    });
}

#[tokio::test]
async fn conflicting_descriptors_are_reported_before_any_manifest_is_read() {
    let (table, probe) = data_manifests(5).await;
    let snapshot = table.metadata().snapshot_by_id(77).unwrap();
    let list = crate::manifest::load_manifest_list(snapshot, table.file_io(), table.metadata())
        .await
        .unwrap();
    let mut descriptors = list.entries().to_vec();
    let mut changed = descriptors[0].clone();
    changed.added_snapshot_id += 1;
    descriptors.push(changed);
    write_descriptor_references(&table, descriptors).await;
    probe.fail(0);

    let stop = StopSource::new();
    let context = request(&stop);
    let jobs = jobs(4);
    for jobs in [None, Some(&jobs)] {
        let error = observe(&table, &context, jobs).await.unwrap_err();
        assert_eq!(error.kind(), ConnectorErrorKind::CorruptData);
        assert_eq!(error.message(), CONFLICTING_MANIFEST_REFERENCE);
        assert_eq!(probe.started(), 0);
    }
}

#[tokio::test]
async fn few_manifests_are_read_in_place_while_every_slot_is_taken() {
    let (table, probe) = data_manifests(MIN_PARALLEL_MANIFESTS - 1).await;
    let jobs = jobs(1);
    let _taken = jobs.slots.acquire().await.unwrap();
    let stop = StopSource::new();
    let snapshot = observe(&table, &request(&stop), Some(&jobs)).await.unwrap();
    assert_eq!(snapshot.files.len(), MIN_PARALLEL_MANIFESTS - 1);
    assert_eq!(probe.peak.load(Ordering::SeqCst), 1);
}

/// The scan entry point is the one that charges what it decodes.
async fn observe_charged(
    table: &Table,
    context: &ConnectorRequestContext,
    jobs: Option<&ManifestJobs>,
) -> Vec<IcebergReadFile> {
    let domain = read_domain_at(table, 77).unwrap();
    let schema = domain.endpoint().schema().unwrap();
    let everything = TupleDomain::all();
    let mut projections = PartitionProjections::new(
        Arc::new(schema),
        table.metadata().format_version(),
        Arc::new(everything),
        ScanBacking::new(Some(&Arc::new(context.clone()))),
    );
    scan_candidates(table, domain, Some(context), jobs, None, &mut projections)
        .await
        .unwrap()
}

#[tokio::test]
async fn parallel_reads_retain_the_same_admitted_storage() {
    let (table, _probe) = table_with_deletes().await;
    let backing = Arc::new(Mutex::new(MetadataBackingProbe::default()));
    // The context does not keep its admission port alive.
    let port = Arc::new(MetadataProbePort(Arc::clone(&backing)));
    let stop = StopSource::new();
    let context = request(&stop).with_io_admission(port.clone());
    let live = || backing.lock().unwrap().live;

    let serial = observe_charged(&table, &context, None).await;
    let retained = live();
    assert!(retained > 0);
    drop(serial);
    assert_eq!(live(), 0);

    let parallel = observe_charged(&table, &context, Some(&jobs(6))).await;
    assert_eq!(live(), retained);
    let serial = observe_charged(&table, &context, None).await;
    assert_same_files(&parallel, &serial);
    drop((parallel, serial));
    assert_eq!(live(), 0);
}
