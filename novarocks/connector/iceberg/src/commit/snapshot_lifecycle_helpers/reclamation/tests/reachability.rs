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

//! The per-round candidate set, pruning decisions and decoded list lifetime are
//! private. These tests use real Avro lists and manifests with hand-picked roots.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use novarocks_connector_api::connector::ConnectorRequestContext;
use novarocks_connector_types::{ConnectorError, ConnectorErrorKind};
use novarocks_resource_api::stop::StopSource;
use tokio::sync::Notify;

use super::super::reachability::{
    DecodeProbe, ExpiredFiles, FileRoots, FormatHint, ReadJobs, ReadProgress,
};
use super::fixtures::Events;
use crate::iceberg::io::FileIO;
use crate::iceberg::spec::ManifestStatus::{Added, Deleted, Existing};
use crate::iceberg::spec::{
    DataContentType, DataFile, DataFileBuilder, DataFileFormat, FormatVersion, ManifestFile,
    ManifestListWriter, ManifestStatus, ManifestWriterBuilder, NestedField, PartitionSpec,
    PrimitiveType, Schema, Struct, Type,
};
use crate::read_snapshot::manifest_jobs::ManifestJobs;
use crate::resources::IcebergCatalogRuntime;

const F: &str = "s3://bucket/table/F.parquet";
const E: &str = "s3://bucket/table/E.parquet";
const P1: &str = "s3://bucket/table/old.puffin";
const P2: &str = "s3://bucket/table/new.puffin";

fn parquet(path: &str, spec: i32) -> DataFileBuilder {
    let mut file = DataFileBuilder::default();
    file.content(DataContentType::Data)
        .file_path(path.to_owned())
        .file_format(DataFileFormat::Parquet)
        .partition(Struct::empty())
        .partition_spec_id(spec)
        .record_count(1)
        .file_size_in_bytes(256);
    file
}

fn data(path: &str) -> DataFile {
    parquet(path, 0).build().unwrap()
}

fn equality(path: &str) -> DataFile {
    parquet(path, 0)
        .content(DataContentType::EqualityDeletes)
        .equality_ids(Some(vec![1]))
        .build()
        .unwrap()
}

fn vector(path: &str, target: &str, offset: i64) -> DataFile {
    parquet(path, 0)
        .content(DataContentType::PositionDeletes)
        .file_format(DataFileFormat::Puffin)
        .referenced_data_file(Some(target.to_owned()))
        .content_offset(Some(offset))
        .content_size_in_bytes(Some(32))
        .build()
        .unwrap()
}

struct Graph {
    original: FileIO,
    events: Arc<Events>,
    version: FormatVersion,
    live: FileRoots,
    removed: Vec<(i64, String, FormatVersion)>,
    statistics: Vec<(String, FormatHint)>,
    probe: Option<DecodeProbe>,
    stop: StopSource,
}

impl Graph {
    fn new(version: FormatVersion) -> Self {
        Self {
            original: FileIO::new_with_memory(),
            events: Arc::default(),
            version,
            live: FileRoots::default(),
            removed: Vec::new(),
            statistics: Vec::new(),
            probe: None,
            stop: StopSource::new(),
        }
    }

    async fn manifest(
        &self,
        name: &str,
        entries: impl IntoIterator<Item = (ManifestStatus, DataFile)>,
    ) -> ManifestFile {
        self.with_spec(name, 0, entries).await
    }

    async fn with_spec(
        &self,
        name: &str,
        spec: i32,
        entries: impl IntoIterator<Item = (ManifestStatus, DataFile)>,
    ) -> ManifestFile {
        let mut entries = entries.into_iter().peekable();
        let data = entries.peek().unwrap().1.content_type() == DataContentType::Data;
        let schema = Schema::builder()
            .with_fields([Arc::new(NestedField::optional(
                1,
                "id",
                Type::Primitive(PrimitiveType::Int),
            ))])
            .build()
            .unwrap();
        let builder = ManifestWriterBuilder::new(
            self.original
                .new_output(format!("s3://bucket/{name}.avro"))
                .unwrap(),
            Some(1),
            Arc::new(schema),
            PartitionSpec::unpartition_spec().with_spec_id(spec),
        );
        let mut writer = match (self.version, data) {
            (FormatVersion::V3, true) => builder.build_v3_data(),
            (FormatVersion::V3, false) => builder.build_v3_deletes(),
            (_, true) => builder.build_v2_data(),
            (_, false) => builder.build_v2_deletes(),
        };
        for (status, file) in entries {
            match status {
                Added => writer.add_file(file, 1),
                Existing => writer.add_existing_file(file, 1, 1, Some(1)),
                Deleted => writer.add_delete_file(file, 1, Some(1)),
            }
            .unwrap();
        }
        let mut manifest = writer.write_manifest_file().await.unwrap();
        manifest.sequence_number = 1;
        manifest.min_sequence_number = 1;
        manifest
    }

    async fn root(
        &mut self,
        id: i64,
        live: bool,
        manifests: impl IntoIterator<Item = ManifestFile>,
    ) -> String {
        let path = format!("s3://bucket/list-{id:03}.avro");
        let output = self
            .original
            .new_output(&path)
            .unwrap()
            .writer()
            .await
            .unwrap();
        let mut writer = if self.version == FormatVersion::V3 {
            ManifestListWriter::v3(output, id, None, id, Some(0))
        } else {
            ManifestListWriter::v2(output, id, None, id)
        };
        writer.add_manifests(manifests.into_iter()).unwrap();
        writer.close().await.unwrap();
        if live {
            self.live.snapshots.insert(id, (path.clone(), self.version));
        } else {
            self.removed.push((id, path.clone(), self.version));
        }
        path
    }

    async fn run(
        self,
        width: usize,
        progress: &mut ReadProgress,
    ) -> Result<ExpiredFiles, ConnectorError> {
        let runtime = IcebergCatalogRuntime::new(tokio::runtime::Handle::current());
        let slots = (width > 0).then(|| ManifestJobs::new(runtime.clone(), width));
        let context = ConnectorRequestContext::try_new(
            Instant::now() + Duration::from_secs(60),
            self.stop.view(),
            novarocks_connector_types::testkit::statement_operation_identity(),
        )
        .unwrap();
        let io = self.events.file_io(self.original);
        let mut jobs = ReadJobs::new(&runtime, slots.as_ref(), &context, &io);
        jobs.probe = self.probe;
        jobs.expired_files(self.live, self.removed, self.statistics, progress)
            .await
    }
}

#[tokio::test]
async fn former_equality_delete_registered_as_data_is_still_reachable() {
    let mut graph = Graph::new(FormatVersion::V2);
    let tagged = graph.manifest("tagged", [(Added, data(F))]).await;
    let delete = graph.manifest("eq", [(Added, equality(E))]).await;
    let truncate_data = graph.manifest("truncate-data", [(Deleted, data(F))]).await;
    let truncate_delete = graph
        .manifest("truncate-delete", [(Deleted, equality(E))])
        .await;
    let registered = graph.manifest("registered", [(Added, data(E))]).await;
    graph.root(1, true, [tagged.clone()]).await;
    let first = graph.root(2, false, [tagged, delete]).await;
    let second = graph.root(3, false, [truncate_data, truncate_delete]).await;
    graph.root(4, true, [registered]).await;
    let events = graph.events.clone();
    let mut progress = ReadProgress::default();
    let files = graph.run(2, &mut progress).await.unwrap();
    assert!(progress.first_failure.is_none());
    assert!(files.content.is_empty());
    assert_eq!(files.manifest_lists, [first, second]);
    assert_eq!(files.manifests.len(), 3);
    assert_eq!(events.count("GET", "s3://bucket/registered.avro"), 1);
    events.assert_only_reads(progress.list_reads + progress.manifest_reads);
}

#[tokio::test]
async fn former_data_can_survive_in_a_delete_manifest_and_deleted_entries_are_not_candidates() {
    let mut graph = Graph::new(FormatVersion::V2);
    let old = graph
        .manifest("retired", [(Existing, data(E)), (Deleted, data(F))])
        .await;
    let new = graph.manifest("active", [(Added, equality(E))]).await;
    graph.root(1, false, [old]).await;
    graph.root(2, true, [new]).await;
    let files = graph.run(4, &mut ReadProgress::default()).await.unwrap();
    assert!(files.content.is_empty());
    assert_eq!(files.manifests, ["s3://bucket/retired.avro"]);
}

#[tokio::test]
async fn a_new_uri_references_the_same_object_but_another_bucket_does_not() {
    let mut graph = Graph::new(FormatVersion::V2);
    let other = "s3://other/table/F.parquet";
    let old = graph
        .manifest("old", [(Added, data(F)), (Added, data(other))])
        .await;
    let alias = graph
        .manifest("alias", [(Added, data("s3a://bucket/table/F.parquet"))])
        .await;
    graph.root(1, false, [old]).await;
    graph.root(2, true, [alias]).await;
    let files = graph.run(4, &mut ReadProgress::default()).await.unwrap();
    assert_eq!(files.content, [other]);
}

#[tokio::test]
async fn object_comparison_tracks_the_backend_path_and_preserves_case_and_escapes() {
    let mut graph = Graph::new(FormatVersion::V2);
    graph.live.statistics.extend(
        [
            "file://localhost/table/part",
            "hdfs://alice@one:8020/table/part",
            "s3a://bucket//table///part",
        ]
        .map(String::from),
    );
    let distinct = [
        "hdfs://one:8021/table/part",
        "hdfs://two:8020/table/part",
        "s3://bucket/table%2Fpart",
        "s3://bucket/table/Part",
    ];
    let same = [
        "/table/./part",
        "file:///table/part",
        "hdfs://bob@one:8020/table//part",
        "s3://bucket/table/part",
    ];
    graph.statistics.extend(
        same.into_iter()
            .chain(distinct)
            .map(|uri| (uri.into(), FormatHint::MayBeData)),
    );
    let files = graph.run(4, &mut ReadProgress::default()).await.unwrap();
    let mut actual = files.statistics;
    actual.sort();
    assert_eq!(actual, distinct);
}

#[tokio::test]
async fn a_local_parent_directory_cannot_be_compared_without_resolving_symlinks() {
    let parent = "file:///table/x/../part";
    let mut graph = Graph::new(FormatVersion::V2);
    graph.live.statistics.insert(parent.into());
    graph
        .statistics
        .push(("/table/part".into(), FormatHint::MayBeData));
    let error = graph
        .run(2, &mut ReadProgress::default())
        .await
        .unwrap_err();
    assert_eq!(error.kind(), ConnectorErrorKind::InvalidRequest);

    let mut graph = Graph::new(FormatVersion::V2);
    graph.statistics = vec![
        (parent.into(), FormatHint::MayBeData),
        ("file:///table/other".into(), FormatHint::Puffin),
    ];
    let mut progress = ReadProgress::default();
    let files = graph.run(2, &mut progress).await.unwrap();
    assert_eq!(files.statistics, ["file:///table/other"]);
    assert_eq!(progress.unprocessed, 1);
    assert_eq!(
        progress.first_failure.unwrap().1.kind(),
        ConnectorErrorKind::InvalidRequest
    );
}

#[tokio::test]
async fn copies_in_rewritten_and_new_partition_specs_protect_the_original_paths() {
    let mut graph = Graph::new(FormatVersion::V2);
    let old = graph
        .manifest("old", [(Added, data(F)), (Added, data(E))])
        .await;
    let other = graph
        .manifest("other", [(Added, data("s3://bucket/another.parquet"))])
        .await;
    let merged = graph
        .manifest(
            "merged",
            [
                (Existing, data(F)),
                (Existing, data("s3://bucket/another.parquet")),
            ],
        )
        .await;
    let in_new_spec = graph
        .with_spec("changed", 1, [(Added, parquet(E, 1).build().unwrap())])
        .await;
    graph.root(1, false, [old, other]).await;
    graph.root(2, true, [merged]).await;
    graph.root(3, true, [in_new_spec]).await;
    let files = graph.run(2, &mut ReadProgress::default()).await.unwrap();
    assert_eq!(
        files.manifests,
        ["s3://bucket/old.avro", "s3://bucket/other.avro"]
    );
    assert!(files.content.is_empty());
}

#[tokio::test]
async fn aliases_of_shared_manifests_and_lists_use_the_live_source_once() {
    let mut graph = Graph::new(FormatVersion::V2);
    let shared = graph.manifest("shared", [(Added, data(F))]).await;
    let mut alias = shared.clone();
    alias.manifest_path = "s3a://bucket/shared.avro".into();
    let old = graph.manifest("old", [(Added, data(E))]).await;
    let retained = graph.root(1, true, [shared]).await;
    graph
        .removed
        .push((9, retained.replace("s3:", "s3a:"), graph.version));
    graph.root(2, false, [alias, old]).await;
    let events = graph.events.clone();
    let mut progress = ReadProgress::default();
    let files = graph.run(2, &mut progress).await.unwrap();
    assert_eq!(files.manifests, ["s3://bucket/old.avro"]);
    assert_eq!(files.content, [E]);
    assert_eq!(progress.list_reads, 2);
    assert_eq!(progress.manifest_reads, 2);
    assert_eq!(events.count("GET", "s3://bucket/shared.avro"), 1);
    events.assert_only_reads(4);
}

#[tokio::test]
async fn replacing_a_vector_retires_its_old_puffin_while_the_data_file_survives() {
    let mut graph = Graph::new(FormatVersion::V3);
    let shared = graph.manifest("data", [(Added, data(F))]).await;
    let old = graph.manifest("old", [(Added, vector(P1, F, 4))]).await;
    let current = graph
        .manifest(
            "current",
            [(Deleted, vector(P1, F, 4)), (Added, vector(P2, F, 4))],
        )
        .await;
    graph.root(1, false, [old, shared.clone()]).await;
    graph.root(2, true, [current, shared]).await;
    let mut progress = ReadProgress::default();
    let files = graph.run(4, &mut progress).await.unwrap();
    assert_eq!(files.content, [P1]);
    assert_eq!(progress.manifest_reads, 2);
    assert_eq!(progress.live_manifests_skipped, 1);
}

#[tokio::test]
async fn a_live_vector_or_statistics_registration_protects_the_whole_puffin() {
    let mut graph = Graph::new(FormatVersion::V3);
    let retired = "s3://bucket/retired.puffin";
    let stats = "s3://bucket/registered.puffin";
    let old = graph
        .manifest(
            "old",
            [
                (Added, vector(P1, F, 4)),
                (Added, vector(P1, E, 36)),
                (Added, vector(retired, "s3://bucket/d.parquet", 4)),
                (Added, vector(stats, "s3://bucket/s.parquet", 4)),
            ],
        )
        .await;
    let current = graph
        .manifest(
            "current",
            [
                (Deleted, vector(P1, F, 4)),
                (Existing, vector(P1, E, 36)),
                (Added, vector(P2, F, 4)),
                (
                    Added,
                    vector("s3://bucket/updated.puffin", "s3://bucket/d.parquet", 4),
                ),
            ],
        )
        .await;
    let data_manifest = graph
        .manifest(
            "data",
            [
                (Added, data(F)),
                (Added, data(E)),
                (Added, data("s3://bucket/d.parquet")),
                (Added, data("s3://bucket/s.parquet")),
            ],
        )
        .await;
    graph.root(1, false, [old, data_manifest.clone()]).await;
    graph.root(2, true, [current, data_manifest]).await;
    graph.live.statistics.insert(stats.into());
    graph
        .statistics
        .push((retired.replace("s3:", "s3a:"), FormatHint::Puffin));
    let events = graph.events.clone();
    let mut progress = ReadProgress::default();
    let files = graph.run(4, &mut progress).await.unwrap();
    assert_eq!(files.content, [retired]);
    assert!(files.statistics.is_empty());
    assert_eq!(progress.live_manifests_skipped, 1);
    assert_eq!(events.count("GET", "s3://bucket/current.avro"), 1);
    events.assert_only_reads(4);
}

#[tokio::test]
async fn statistics_alone_must_still_check_live_vectors_and_partition_files() {
    let mut graph = Graph::new(FormatVersion::V3);
    let dv = graph
        .manifest("deletes", [(Existing, vector(P1, F, 4))])
        .await;
    let active = graph.manifest("data", [(Existing, data(F))]).await;
    graph.root(1, true, [dv, active]).await;
    graph.statistics = vec![
        (P1.into(), FormatHint::Puffin),
        (F.into(), FormatHint::MayBeData),
        (P2.into(), FormatHint::Puffin),
    ];
    let mut progress = ReadProgress::default();
    let files = graph.run(4, &mut progress).await.unwrap();
    assert_eq!(files.statistics, [P2]);
    assert_eq!(progress.manifest_reads, 2);
    assert_eq!(progress.list_reads, 1);
}

#[tokio::test]
async fn duplicate_sources_choose_content_then_the_first_original_uri() {
    let mut graph = Graph::new(FormatVersion::V2);
    for (id, path) in [(1, "s3a://bucket/table/F.parquet"), (2, F)] {
        let manifest = graph
            .manifest(&format!("source-{id}"), [(Added, data(path))])
            .await;
        graph.root(id, false, [manifest]).await;
    }
    graph
        .statistics
        .push(("s3://bucket//table/F.parquet".into(), FormatHint::MayBeData));
    let files = graph.run(4, &mut ReadProgress::default()).await.unwrap();
    assert_eq!(files.content, [F]);
    assert!(files.statistics.is_empty());
}

#[tokio::test]
async fn missing_expired_files_and_failed_reads_do_not_stop_independent_work() {
    let mut graph = Graph::new(FormatVersion::V2);
    let missing = graph.root(1, false, []).await;
    let denied = graph.root(2, false, []).await;
    graph.events.fail(&missing, ConnectorErrorKind::NotFound);
    graph
        .events
        .fail(&denied, ConnectorErrorKind::PermissionDenied);
    let mut manifests = Vec::new();
    for (name, kind) in [
        ("missing", ConnectorErrorKind::NotFound),
        ("denied", ConnectorErrorKind::PermissionDenied),
    ] {
        let file = graph.manifest(name, [(Added, data(E))]).await;
        graph.events.fail(&file.manifest_path, kind);
        manifests.push(file);
    }
    manifests.push(
        graph
            .manifest(
                "ok",
                [(Existing, data(F)), (Added, data("unsupported://bucket/f"))],
            )
            .await,
    );
    let kept = graph.root(3, false, manifests).await;
    let mut progress = ReadProgress::default();
    let files = graph.run(2, &mut progress).await.unwrap();
    assert_eq!(files.manifest_lists, [kept]);
    assert_eq!(files.manifests, ["s3://bucket/ok.avro"]);
    assert_eq!(files.content, [F]);
    assert_eq!(progress.unprocessed, 3);
    assert_eq!(
        progress.first_failure.unwrap().1.kind(),
        ConnectorErrorKind::PermissionDenied
    );
}

#[tokio::test]
async fn missing_live_list_never_releases_any_objects_and_cancellation_wins() {
    for cancel in [false, true] {
        let mut graph = Graph::new(FormatVersion::V2);
        graph.root(1, false, []).await;
        let current = graph.root(2, true, []).await;
        graph.events.fail(&current, ConnectorErrorKind::NotFound);
        if cancel {
            graph.events.cancel_on_read(&current, graph.stop.clone());
        }
        let error = graph
            .run(2, &mut ReadProgress::default())
            .await
            .unwrap_err();
        assert_eq!(
            error.kind(),
            if cancel {
                ConnectorErrorKind::Cancelled
            } else {
                ConnectorErrorKind::NotFound
            }
        );
    }
}

#[tokio::test]
async fn a_failed_live_manifest_withholds_every_unresolved_object() {
    for fail_deletes in [true, false] {
        let mut graph = Graph::new(FormatVersion::V3);
        let expired = graph.manifest("expired", [(Added, data(E))]).await;
        let retired_list = graph.root(1, false, [expired]).await;
        let deletes = graph.manifest("vectors", [(Added, vector(P1, F, 4))]).await;
        let current = graph.manifest("current", [(Added, data(F))]).await;
        let failed = if fail_deletes { &deletes } else { &current };
        graph
            .events
            .fail(&failed.manifest_path, ConnectorErrorKind::NotFound);
        graph.root(2, true, [deletes, current]).await;
        graph.statistics = vec![
            (P2.into(), FormatHint::Puffin),
            (F.into(), FormatHint::MayBeData),
        ];
        let mut progress = ReadProgress::default();
        let files = graph.run(2, &mut progress).await.unwrap();
        assert_eq!(files.manifests, ["s3://bucket/expired.avro"]);
        assert_eq!(files.manifest_lists, [retired_list]);
        assert!(files.content.is_empty());
        if fail_deletes {
            assert!(files.statistics.is_empty());
            assert_eq!(progress.unprocessed, 3);
            assert_eq!(progress.manifest_reads, 2);
        } else {
            assert_eq!(files.statistics, [P2]);
            assert_eq!(progress.unprocessed, 2);
        }
        assert_eq!(progress.live_manifests_skipped, 0);
        assert_eq!(
            progress.first_failure.unwrap().1.kind(),
            ConnectorErrorKind::NotFound
        );
    }
}

#[tokio::test]
async fn unresolved_live_targets_fail_at_the_level_where_the_address_was_needed() {
    for entry in [false, true] {
        let mut graph = Graph::new(FormatVersion::V2);
        let old = graph.manifest("expired", [(Added, data(E))]).await;
        graph.root(1, false, [old]).await;
        let mut file = graph
            .manifest("current", [(Added, data("unsupported://bucket/data"))])
            .await;
        if !entry {
            file.manifest_path = "unsupported://bucket/live".into();
        }
        graph.root(2, true, [file]).await;
        let mut progress = ReadProgress::default();
        let result = graph.run(4, &mut progress).await;
        if entry {
            let files = result.unwrap();
            assert!(files.content.is_empty());
            assert_eq!(files.manifests, ["s3://bucket/expired.avro"]);
            assert_eq!(progress.unprocessed, 1);
        } else {
            assert!(result.is_err());
        }
    }
}

#[tokio::test]
async fn an_empty_candidate_set_stops_new_reads_without_losing_in_flight_failures() {
    for fail in [false, true] {
        let mut graph = Graph::new(FormatVersion::V2);
        let mut live = Vec::new();
        for i in 0..5 {
            live.push(
                graph
                    .manifest(
                        &format!("d{i}"),
                        [(Added, data(&format!("s3://bucket/{i}")))],
                    )
                    .await,
            );
        }
        graph
            .statistics
            .push(("s3://bucket/0".into(), FormatHint::MayBeData));
        let first = graph.events.hold(&live[0].manifest_path);
        let second = graph.events.hold(&live[1].manifest_path);
        if fail {
            graph
                .events
                .fail(&live[1].manifest_path, ConnectorErrorKind::PermissionDenied);
        }
        graph.root(1, true, live).await;
        let events = graph.events.clone();
        let released = Arc::new(Notify::new());
        struct Release(Arc<Notify>);
        impl Drop for Release {
            fn drop(&mut self) {
                self.0.notify_one();
            }
        }
        let signal = released.clone();
        graph.probe = Some(Arc::new(move |path| {
            if path.ends_with("d0.avro") {
                Box::new(Release(signal.clone()))
            } else {
                Box::new(())
            }
        }));
        let mut progress = ReadProgress::default();
        let (result, ()) = tokio::join!(graph.run(2, &mut progress), async {
            events.wait_for_reads(3).await;
            first.add_permits(1);
            released.notified().await;
            second.add_permits(1);
        });
        assert!(result.unwrap().statistics.is_empty());
        assert_eq!(progress.manifest_reads, 2);
        assert_eq!(progress.first_failure.is_some(), fail);
        assert_eq!(progress.unprocessed, 0);
        assert_eq!(progress.live_manifests_skipped, 3);
        events.assert_only_reads(3);
    }
}

#[derive(Default)]
struct Results {
    outstanding: AtomicUsize,
    peak: AtomicUsize,
    released: AtomicUsize,
    changed: Notify,
}

struct DecodedList(Arc<Results>);
impl Drop for DecodedList {
    fn drop(&mut self) {
        self.0.outstanding.fetch_sub(1, Ordering::SeqCst);
        self.0.released.fetch_add(1, Ordering::SeqCst);
        self.0.changed.notify_one();
    }
}

#[tokio::test]
async fn shared_lists_are_consumed_and_released_before_the_last_one_arrives() {
    let mut graph = Graph::new(FormatVersion::V2);
    let mut shared = Vec::new();
    for index in 0..200 {
        shared.push(
            graph
                .manifest(
                    &format!("shared-{index}"),
                    [(Existing, data(&format!("s3://bucket/file-{index}")))],
                )
                .await,
        );
    }
    for id in 1..=240 {
        graph.root(id, true, shared.clone()).await;
    }
    graph.statistics.push((E.into(), FormatHint::MayBeData));
    let events = graph.events.clone();
    let last = events.hold("s3://bucket/list-240.avro");
    let results = Arc::new(Results::default());
    let observe = results.clone();
    graph.probe = Some(Arc::new(move |path| {
        if path.contains("/list-") {
            let count = observe.outstanding.fetch_add(1, Ordering::SeqCst) + 1;
            observe.peak.fetch_max(count, Ordering::SeqCst);
            Box::new(DecodedList(observe.clone()))
        } else {
            Box::new(())
        }
    }));
    let mut progress = ReadProgress::default();
    let (result, ()) = tokio::join!(graph.run(4, &mut progress), async {
        events.wait_for_reads(240).await;
        while results.released.load(Ordering::SeqCst) != 239 {
            results.changed.notified().await;
        }
        assert_eq!(results.outstanding.load(Ordering::SeqCst), 0);
        last.add_permits(1);
    });
    assert_eq!(result.unwrap().statistics, [E]);
    assert!(results.peak.load(Ordering::SeqCst) <= 4);
    assert_eq!(results.released.load(Ordering::SeqCst), 240);
    assert_eq!(progress.list_reads, 240);
    assert_eq!(progress.manifest_reads, 200);
    for descriptor in &shared {
        assert_eq!(events.count("GET", &descriptor.manifest_path), 1);
    }
    events.assert_only_reads(440);
}

#[tokio::test]
async fn reads_follow_the_stage_width_and_decoding_leaves_the_statement_thread_free() {
    for (width, count, expected) in [(2, 4, 2), (0, 4, 1), (2, 3, 1)] {
        let mut graph = Graph::new(FormatVersion::V2);
        let events = graph.events.clone();
        let mut gates = Vec::new();
        for id in 1..=count {
            let path = graph.root(id, false, []).await;
            gates.push(events.hold(&path));
        }
        let entered = Arc::new(Notify::new());
        let signal = entered.clone();
        let (resume, wait) = std::sync::mpsc::channel();
        let wait = Mutex::new(wait);
        graph.probe = Some(Arc::new(move |path| {
            if path.ends_with("list-001.avro") {
                signal.notify_one();
                wait.lock()
                    .unwrap()
                    .recv_timeout(Duration::from_secs(10))
                    .unwrap();
            }
            Box::new(())
        }));
        let mut progress = ReadProgress::default();
        let (result, ()) = tokio::join!(graph.run(width, &mut progress), async {
            events.wait_for_reads(expected).await;
            gates[0].add_permits(1);
            entered.notified().await;
            resume.send(()).unwrap();
            for gate in &gates[1..] {
                gate.add_permits(1);
            }
        });
        assert_eq!(result.unwrap().manifest_lists.len(), count as usize);
        assert_eq!(events.peak.load(Ordering::SeqCst), expected);
    }
}

#[tokio::test]
async fn current_roots_cover_branches_tags_unreferenced_history_and_both_statistics_kinds() {
    use crate::iceberg::spec::{
        Operation, PartitionStatisticsFile, Snapshot, SnapshotReference, SnapshotRetention,
        StatisticsFile, Summary,
    };
    let mut graph = Graph::new(FormatVersion::V2);
    let mut builder = super::metadata().into_builder(None);
    let mut candidates = Vec::new();
    for id in 1..=3 {
        let path = format!("s3://bucket/part-{id}.parquet");
        let file = graph
            .manifest(&format!("m{id}"), [(Added, data(&path))])
            .await;
        let list = graph.root(id, true, [file]).await;
        let snapshot = Snapshot::builder()
            .with_snapshot_id(id)
            .with_sequence_number(id)
            .with_timestamp_ms(id * 1000)
            .with_manifest_list(list)
            .with_schema_id(0)
            .with_summary(Summary {
                operation: Operation::Append,
                additional_properties: Default::default(),
            })
            .build();
        builder = builder.add_snapshot(snapshot).unwrap();
        candidates.push((Existing, data(&path)));
    }
    let metadata = builder
        .set_ref(
            "dev",
            SnapshotReference::new(1, SnapshotRetention::branch(None, None, None)),
        )
        .unwrap()
        .set_ref(
            "v2",
            SnapshotReference::new(
                2,
                SnapshotRetention::Tag {
                    max_ref_age_ms: None,
                },
            ),
        )
        .unwrap()
        .set_statistics(StatisticsFile {
            snapshot_id: 1,
            statistics_path: P1.into(),
            file_size_in_bytes: 256,
            file_footer_size_in_bytes: 64,
            key_metadata: None,
            blob_metadata: Vec::new(),
        })
        .set_partition_statistics(PartitionStatisticsFile {
            snapshot_id: 3,
            statistics_path: F.into(),
            file_size_in_bytes: 256,
        })
        .build()
        .unwrap()
        .metadata;
    graph.live = FileRoots::from_metadata(&metadata);
    candidates.push((Added, data(F)));
    let old = graph.manifest("expired", candidates).await;
    graph.root(4, false, [old]).await;
    graph
        .statistics
        .push((P1.replace("s3:", "s3a:"), FormatHint::Puffin));
    let mut progress = ReadProgress::default();
    let files = graph.run(2, &mut progress).await.unwrap();
    assert!(files.content.is_empty());
    assert!(files.statistics.is_empty());
    assert_eq!(files.manifests, ["s3://bucket/expired.avro"]);
    assert_eq!(progress.list_reads, 4);
    assert_eq!(progress.manifest_reads, 4);
}

#[tokio::test]
async fn audited_roots_exclude_the_lost_snapshot_and_its_statistics_before_any_read() {
    let mut graph = Graph::new(FormatVersion::V2);
    let protected = graph.root(1, false, []).await;
    graph.live.snapshots.insert(1, (protected, graph.version));
    graph.live.statistics.insert(P1.into());
    graph
        .statistics
        .push((P1.replace("s3:", "s3a:"), FormatHint::Puffin));
    let events = graph.events.clone();
    let files = graph.run(4, &mut ReadProgress::default()).await.unwrap();
    assert!(files.manifest_lists.is_empty());
    assert!(files.statistics.is_empty());
    events.assert_only_reads(0);
}
