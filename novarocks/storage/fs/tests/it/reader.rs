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

use std::num::NonZeroUsize;
use std::time::{Duration, Instant};

use arrow::array::{Array, Int32Array, Int64Array, StringArray};
use bytes::BytesMut;
use novarocks_connector_types::ConnectorValue;
use novarocks_fs::{
    CacheOptions, DataCachePolicy, FileErrorKind, FileFormat, FileProjection, FileRangeScope,
    FileRangeService, FileReadRange, FsAccessResolver, ParquetInterpretationPolicy,
    PreparedFileInput, inspect_parquet_metadata, open_file_reader, open_file_reader_async,
    open_file_reader_with_parquet_inspection,
};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

use crate::common::{Fixture, between, collect, file_cache};

#[test]
fn exact_range_cache_requires_the_same_worker_domain_file_version_and_geometry() {
    use novarocks_connector_types::StorageAccessDomainId;
    use novarocks_fs::{FileCancellation, FileIdentity};

    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("bytes.bin");
    std::fs::write(&path, b"01234567").unwrap();
    let cache = file_cache(4096);
    let resolver = FsAccessResolver::new().with_file_cache(cache.clone());
    let fixture = Fixture::from_path_with_resolver(directory, path, &resolver);
    let file = &fixture
        .file
        .access()
        .bind(
            0,
            fixture
                .file
                .identity()
                .clone()
                .with_generation(novarocks_fs::FileGeneration::immutable([1; 16], 41)),
        )
        .unwrap();
    let location = file.identity().path();
    let cancellation = FileCancellation::new();
    let private = std::fs::read(location).unwrap();
    cache
        .populate(file, 2, &private[2..6], &cancellation)
        .unwrap();
    let hit = cache.lookup(file, 2, 4).unwrap();
    assert_eq!(hit.as_ref(), b"2345");
    assert_ne!(hit.as_ptr(), private[2..6].as_ptr());
    assert!(cache.lookup(file, 2, 3).is_none());
    assert!(cache.lookup(file, 1, 4).is_none());

    let resolve = |resolver: &FsAccessResolver, domain| {
        fixture
            .io
            .handle()
            .block_on(resolver.resolve_location_async(domain, location, None, &cancellation))
            .unwrap()
            .bind_location(location, file.identity().clone())
            .unwrap()
    };
    let same = resolve(&resolver, file.access_domain());
    assert_eq!(cache.lookup(&same, 2, 4).unwrap().as_ptr(), hit.as_ptr());
    let green = resolve(&resolver, StorageAccessDomainId::from_bytes([2; 32]));
    assert!(cache.lookup(&green, 2, 4).is_none());
    let other = file_cache(4096);
    let separate = resolve(
        &FsAccessResolver::new().with_file_cache(other.clone()),
        file.access_domain(),
    );
    assert!(other.lookup(&separate, 2, 4).is_none());
    assert!(cache.lookup(&separate, 2, 4).is_none());
    let version = |size, mtime| {
        file.access()
            .bind(0, FileIdentity::new(location, size, mtime))
            .unwrap()
    };
    let different_size = file
        .access()
        .bind(
            0,
            FileIdentity::new(location, 9, Some(7))
                .with_generation(novarocks_fs::FileGeneration::immutable([1; 16], 41)),
        )
        .unwrap();
    assert!(cache.lookup(&different_size, 2, 4).is_none());
    for (table, added) in [([2; 16], 41), ([1; 16], 42)] {
        let other = file
            .access()
            .bind(
                0,
                file.identity()
                    .clone()
                    .with_generation(novarocks_fs::FileGeneration::immutable(table, added)),
            )
            .unwrap();
        assert!(cache.lookup(&other, 2, 4).is_none());
    }
    let weight = cache.indexed_bytes();
    let unversioned = version(8, None);
    cache
        .populate(&unversioned, 2, &private[2..6], &cancellation)
        .unwrap();
    assert!(cache.lookup(&version(8, Some(0)), 2, 4).is_none());
    assert!(cache.lookup(&unversioned, 2, 4).is_none());
    assert!(cache.lookup(&fixture.file, 2, 4).is_none());
    assert_eq!(cache.indexed_bytes(), weight);
    assert_eq!(cache.lookup(file, 2, 4).unwrap(), hit);
}

#[test]
fn parquet_metadata_inspection_reports_stable_footer_facts() {
    let fixture = Fixture::parquet();
    let request = fixture.request(
        FileFormat::Parquet(novarocks_fs::ParquetInterpretationPolicy::UseArrowHint),
        FileProjection::All,
        1024,
        1024 * 1024,
    );
    let expected = {
        let file = std::fs::File::open(fixture.file.location().path()).expect("open fixture");
        let builder = ParquetRecordBatchReaderBuilder::try_new(file).expect("read fixture footer");
        builder
            .metadata()
            .row_groups()
            .iter()
            .enumerate()
            .map(|(ordinal, row_group)| {
                (
                    u32::try_from(ordinal).expect("fixture ordinal fits u32"),
                    u64::try_from(row_group.compressed_size())
                        .expect("fixture compressed size is non-negative"),
                    u64::try_from(row_group.num_rows()).expect("fixture row count is non-negative"),
                )
            })
            .collect::<Vec<_>>()
    };

    let first = inspect_parquet_metadata(
        fixture.file.clone(),
        None,
        request.context.clone(),
        novarocks_fs::ParquetInterpretationPolicy::UseArrowHint,
    )
    .expect("inspect fixture footer");
    let second = inspect_parquet_metadata(
        fixture.file.clone(),
        None,
        request.context,
        novarocks_fs::ParquetInterpretationPolicy::UseArrowHint,
    )
    .expect("inspect fixture footer again");

    assert_eq!(
        first.schema(),
        second.schema(),
        "footer schema must be stable"
    );
    assert_eq!(
        first.physical_columns(),
        second.physical_columns(),
        "physical descriptors must be stable"
    );
    assert_eq!(
        first.row_groups(),
        second.row_groups(),
        "layout must be stable"
    );
    assert_eq!(
        first.row_groups().len(),
        2,
        "fixture has two real row groups"
    );
    assert_eq!(
        first
            .row_groups()
            .iter()
            .map(|layout| (layout.ordinal, layout.compressed_bytes, layout.row_count))
            .collect::<Vec<_>>(),
        expected
    );
    assert!(
        first
            .row_groups()
            .iter()
            .all(|layout| layout.compressed_bytes > 0)
    );
    assert_eq!(
        first
            .row_groups()
            .iter()
            .map(|layout| layout.row_count)
            .sum::<u64>(),
        8,
        "layout preserves total fixture row coverage"
    );
    assert_eq!(first.physical_columns().len(), 2);
    let id_stats = first
        .column_statistics(0, 0)
        .expect("fixture writes id statistics");
    assert_eq!(id_stats.null_count(), Some(0));
    assert!(id_stats.min_is_exact());
    assert!(id_stats.max_is_exact());
}

#[test]
fn parquet_metadata_inspection_rejects_corrupt_footer() {
    let fixture = Fixture::parquet();
    let path = fixture.file.location().path();
    let mut bytes = std::fs::read(path).expect("read fixture");
    *bytes.last_mut().expect("Parquet fixture is non-empty") ^= 0xff;
    std::fs::write(path, bytes).expect("corrupt footer marker");
    let request = fixture.request(
        FileFormat::Parquet(novarocks_fs::ParquetInterpretationPolicy::UseArrowHint),
        FileProjection::All,
        1024,
        1024 * 1024,
    );

    let error = inspect_parquet_metadata(
        fixture.file.clone(),
        None,
        request.context,
        novarocks_fs::ParquetInterpretationPolicy::UseArrowHint,
    )
    .expect_err("corrupt footer must not produce a layout");

    assert_eq!(error.kind(), FileErrorKind::Corrupt);
    assert!(
        error
            .to_string()
            .contains("inspect Parquet metadata failed"),
        "inspection keeps a typed footer failure boundary: {error}"
    );
}

#[test]
fn parquet_metadata_inspection_honors_cancel_and_deadline_before_footer_io() {
    let fixture = Fixture::parquet();
    let cancelled = fixture.request(
        FileFormat::Parquet(novarocks_fs::ParquetInterpretationPolicy::UseArrowHint),
        FileProjection::All,
        1024,
        1024 * 1024,
    );
    cancelled.context.cancellation.cancel();
    assert_eq!(
        inspect_parquet_metadata(
            fixture.file.clone(),
            None,
            cancelled.context,
            novarocks_fs::ParquetInterpretationPolicy::UseArrowHint
        )
        .expect_err("cancelled inspection must not load a footer")
        .kind(),
        FileErrorKind::Cancelled
    );

    let mut expired = fixture.request(
        FileFormat::Parquet(novarocks_fs::ParquetInterpretationPolicy::UseArrowHint),
        FileProjection::All,
        1024,
        1024 * 1024,
    );
    expired.context.deadline = Some(Instant::now() - Duration::from_millis(1));
    assert_eq!(
        inspect_parquet_metadata(
            fixture.file.clone(),
            None,
            expired.context,
            novarocks_fs::ParquetInterpretationPolicy::UseArrowHint
        )
        .expect_err("expired inspection must not load a footer")
        .kind(),
        FileErrorKind::DeadlineExceeded
    );
}

#[test]
fn parquet_projects_all_root_columns() {
    let fixture = Fixture::parquet();
    let mut reader = open_file_reader(fixture.request(
        FileFormat::Parquet(novarocks_fs::ParquetInterpretationPolicy::UseArrowHint),
        FileProjection::All,
        1024,
        1024 * 1024,
    ))
    .expect("open reader");
    let batches = collect(reader.as_mut()).expect("read Parquet");
    assert_eq!(
        batches
            .iter()
            .map(|batch| batch.batch.num_rows())
            .sum::<usize>(),
        8
    );
    assert_eq!(batches[0].batch.num_columns(), 2);
}

#[test]
fn parquet_decoder_consumes_prepared_whole_file_without_source_io() {
    let fixture = Fixture::parquet();
    let path = fixture.file.location().path();
    let bytes = std::fs::read(path).expect("read fixture backing");
    let prepared = PreparedFileInput::new(&fixture.file, 0, BytesMut::from(bytes.as_slice()))
        .expect("prepared whole file");
    let mut request = fixture.request(
        FileFormat::Parquet(novarocks_fs::ParquetInterpretationPolicy::UseArrowHint),
        FileProjection::All,
        1024,
        1024 * 1024,
    );
    request.prepared_input = Some(prepared);
    std::fs::remove_file(path).expect("remove source to prove decoder needs no GET");
    let mut reader = open_file_reader(request).expect("open from prepared input");
    let batches = collect(reader.as_mut()).expect("decode prepared input");
    assert_eq!(
        batches
            .iter()
            .map(|batch| batch.batch.num_rows())
            .sum::<usize>(),
        8
    );
    assert_eq!(reader.metrics_snapshot().read_requests, 0);
    assert_eq!(reader.metrics_snapshot().bytes_read, 0);
}

#[test]
fn parquet_decoder_promotes_partial_backing_and_reads_only_its_gap() {
    let fixture = Fixture::parquet();
    let bytes = std::fs::read(fixture.file.location().path()).expect("read fixture backing");
    let covered = bytes.len() / 2;
    let prepared = PreparedFileInput::new(&fixture.file, 0, BytesMut::from(&bytes[..covered]))
        .expect("prepared first half");
    let service = FileRangeService::new(
        NonZeroUsize::new(2).unwrap(),
        NonZeroUsize::new(2).unwrap(),
        NonZeroUsize::new(2).unwrap(),
        fixture.io.clone(),
    );
    let mut request = fixture.request(
        FileFormat::Parquet(novarocks_fs::ParquetInterpretationPolicy::UseArrowHint),
        FileProjection::All,
        1024,
        1024 * 1024,
    );
    request.prepared_input = Some(prepared);
    request.context.range = Some(service.bind(
        FileRangeScope::for_test(1, 0, 1, 1, 0, 1).unwrap(),
        Default::default(),
        Default::default(),
    ));
    let mut reader = open_file_reader(request).expect("open from partial input");
    let batches = collect(reader.as_mut()).expect("decode promoted input");
    assert_eq!(
        batches
            .iter()
            .map(|batch| batch.batch.num_rows())
            .sum::<usize>(),
        8
    );
    let metrics = reader.metrics_snapshot();
    assert_eq!(metrics.bytes_read, (bytes.len() - covered) as u64);
    assert_eq!(metrics.partial_prefetch_copy_bytes, covered as u64);
}

#[test]
fn parquet_projects_root_names() {
    let fixture = Fixture::parquet();
    let mut reader = open_file_reader(fixture.request(
        FileFormat::Parquet(novarocks_fs::ParquetInterpretationPolicy::UseArrowHint),
        FileProjection::RootNames(vec!["name".to_string()]),
        1024,
        1024 * 1024,
    ))
    .expect("open reader");
    let batches = collect(reader.as_mut()).expect("read Parquet");
    assert_eq!(batches[0].batch.num_columns(), 1);
    assert!(batches[0].batch.column(0).as_any().is::<StringArray>());
}

#[test]
fn parquet_projects_root_indices() {
    let fixture = Fixture::parquet();
    let mut reader = open_file_reader(fixture.request(
        FileFormat::Parquet(novarocks_fs::ParquetInterpretationPolicy::UseArrowHint),
        FileProjection::RootIndices(vec![0]),
        1024,
        1024 * 1024,
    ))
    .expect("open reader");
    let batches = collect(reader.as_mut()).expect("read Parquet");
    assert!(batches[0].batch.column(0).as_any().is::<Int32Array>());
}

#[test]
fn parquet_projects_field_ids() {
    let fixture = Fixture::parquet();
    let mut reader = open_file_reader(fixture.request(
        FileFormat::Parquet(novarocks_fs::ParquetInterpretationPolicy::UseArrowHint),
        FileProjection::FieldIds(vec![20]),
        1024,
        1024 * 1024,
    ))
    .expect("open reader");
    let batches = collect(reader.as_mut()).expect("read Parquet");
    assert_eq!(batches[0].batch.schema().field(0).name(), "name");
    assert_eq!(
        batches[0]
            .batch
            .schema()
            .field(0)
            .metadata()
            .get(parquet::arrow::PARQUET_FIELD_ID_META_KEY)
            .map(String::as_str),
        Some("20"),
        "physical Parquet decoding must retain field IDs for Iceberg schema evolution"
    );
}

#[test]
fn parquet_range_selects_row_group_by_physical_offset() {
    let fixture = Fixture::parquet();
    let file = std::fs::File::open(fixture.file.location().path()).expect("open fixture");
    let builder = ParquetRecordBatchReaderBuilder::try_new(file).expect("metadata");
    let second = builder.metadata().row_group(1);
    let start = second.columns()[0]
        .dictionary_page_offset()
        .unwrap_or_else(|| second.columns()[0].data_page_offset())
        .min(second.columns()[0].data_page_offset()) as u64;
    let mut request = fixture.request(
        FileFormat::Parquet(novarocks_fs::ParquetInterpretationPolicy::UseArrowHint),
        FileProjection::All,
        1024,
        1024 * 1024,
    );
    request.range = FileReadRange::bounded(start, fixture.file.identity().file_size() - start)
        .expect("bounded range");
    let mut reader = open_file_reader(request).expect("open reader");
    let batches = collect(reader.as_mut()).expect("read Parquet");
    assert_eq!(
        batches
            .iter()
            .map(|batch| batch.batch.num_rows())
            .sum::<usize>(),
        4
    );
    assert_eq!(
        batches[0].physical_row_positions.as_ref().unwrap().value(0),
        4
    );
}

#[test]
fn parquet_predicate_prunes_row_groups() {
    let fixture = Fixture::parquet();
    let mut request = fixture.request(
        FileFormat::Parquet(novarocks_fs::ParquetInterpretationPolicy::UseArrowHint),
        FileProjection::All,
        1024,
        1024 * 1024,
    );
    request.predicates = [between(0, Some(ConnectorValue::Integer(4)), None)].into();
    let mut reader = open_file_reader(request).expect("open reader");
    let batches = collect(reader.as_mut()).expect("read Parquet");
    assert_eq!(
        batches
            .iter()
            .map(|batch| batch.batch.num_rows())
            .sum::<usize>(),
        4
    );
    assert_eq!(
        batches[0].physical_row_positions.as_ref().unwrap().value(0),
        4
    );
}

#[test]
fn parquet_predicate_page_index_prunes_rows_and_records_effect() {
    let fixture = Fixture::parquet();
    let mut request = fixture.request(
        FileFormat::Parquet(novarocks_fs::ParquetInterpretationPolicy::UseArrowHint),
        FileProjection::All,
        1024,
        1024 * 1024,
    );
    request.options.enable_parquet_reader_page_index = true;
    request.row_groups = Some(vec![0]);
    request.predicates = [between(0, Some(ConnectorValue::Integer(2)), None)].into();

    let mut reader = open_file_reader(request).expect("open page-index reader");
    let batches = collect(reader.as_mut()).expect("read pruned pages");
    assert_eq!(
        batches
            .iter()
            .map(|batch| batch.batch.num_rows())
            .sum::<usize>(),
        2
    );
    assert_eq!(
        batches[0].physical_row_positions.as_ref().unwrap().values(),
        &[2, 3]
    );
    let metrics = reader.metrics_snapshot();
    assert_eq!(metrics.page_index_attempts, 1);
    assert_eq!(metrics.page_index_fallbacks, 0);
    assert_eq!(metrics.page_index_rows_considered, 4);
    assert_eq!(metrics.page_index_rows_pruned, 2);
}

#[test]
fn parquet_predicate_page_index_falls_back_for_incomparable_bounds() {
    let fixture = Fixture::parquet();
    let mut request = fixture.request(
        FileFormat::Parquet(novarocks_fs::ParquetInterpretationPolicy::UseArrowHint),
        FileProjection::All,
        1024,
        1024 * 1024,
    );
    request.options.enable_parquet_reader_page_index = true;
    request.row_groups = Some(vec![0]);
    // The leaf is a plain INT32, not a timestamp: its bounds say nothing
    // about a condition on one.
    request.predicates = [between(0, Some(ConnectorValue::TimestampMicros(2)), None)].into();

    let mut reader = open_file_reader(request).expect("open page-index reader");
    let batches = collect(reader.as_mut()).expect("read fallback pages");
    assert_eq!(
        batches
            .iter()
            .map(|batch| batch.batch.num_rows())
            .sum::<usize>(),
        4,
        "incomparable page bounds must preserve the whole row group"
    );
    let metrics = reader.metrics_snapshot();
    assert_eq!(metrics.page_index_attempts, 1);
    assert_eq!(metrics.page_index_fallbacks, 1);
    assert_eq!(metrics.page_index_rows_considered, 4);
    assert_eq!(metrics.page_index_rows_pruned, 0);
}

#[test]
fn parquet_page_index_read_loads_indexes_from_scan_local_inspection() {
    let fixture = Fixture::parquet();
    let inspection = fixture.request(
        FileFormat::Parquet(ParquetInterpretationPolicy::UseArrowHint),
        FileProjection::All,
        1024,
        1024 * 1024,
    );
    let inspection = inspect_parquet_metadata(
        fixture.file.clone(),
        None,
        inspection.context,
        ParquetInterpretationPolicy::UseArrowHint,
    )
    .expect("inspect footer without page indexes");
    assert!(inspection.raw_metadata().page_index().is_none());

    let mut request = fixture.request(
        FileFormat::Parquet(novarocks_fs::ParquetInterpretationPolicy::UseArrowHint),
        FileProjection::All,
        1024,
        1024 * 1024,
    );
    request.options.enable_parquet_reader_page_index = true;
    request.row_groups = Some(vec![0]);
    request.predicates = [between(0, Some(ConnectorValue::Integer(2)), None)].into();
    let mut reader = open_file_reader_with_parquet_inspection(request, Some(&inspection))
        .expect("load page indexes for the same scan");
    let batches = collect(reader.as_mut()).expect("read page-index selection");
    assert_eq!(
        batches
            .iter()
            .map(|batch| batch.batch.num_rows())
            .sum::<usize>(),
        2
    );
    let metrics = reader.metrics_snapshot();
    assert_eq!(metrics.page_index_fallbacks, 0);
    assert_eq!(metrics.page_index_rows_pruned, 2);
}

fn range_policy(read: bool, fill: bool) -> DataCachePolicy {
    DataCachePolicy::external(CacheOptions {
        enable_scan_datacache: read,
        enable_populate_datacache: fill,
        enable_datacache_async_populate_mode: false,
        enable_datacache_io_adaptor: false,
        enable_cache_select: false,
        datacache_evict_probability: 100,
        datacache_priority: 0,
        datacache_ttl_seconds: 0,
        datacache_sharing_work_period: None,
    })
}

fn pyarrow_range_fixture(resolver: &FsAccessResolver) -> Fixture {
    use sha2::{Digest, Sha256};
    let root =
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/data/writer-corpus/pyarrow");
    let manifest: serde_json::Value =
        serde_json::from_slice(&std::fs::read(root.join("pyarrow-manifest.json")).unwrap())
            .unwrap();
    let bytes = std::fs::read(root.join("pyarrow-23.0.1.parquet")).unwrap();
    assert_eq!(
        format!("{:x}", Sha256::digest(&bytes)),
        manifest["sha256"].as_str().unwrap()
    );
    assert_eq!(bytes.len(), 73_651);
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("ranges.parquet");
    std::fs::write(&path, bytes).unwrap();
    let mut fixture = Fixture::from_path_with_resolver(directory, path, resolver);
    fixture.file = fixture
        .file
        .access()
        .bind(
            0,
            fixture
                .file
                .identity()
                .clone()
                .with_generation(novarocks_fs::FileGeneration::immutable([1; 16], 41)),
        )
        .unwrap();
    fixture
}

/// Keep the footer outside the data request count. The first id chunk is
/// larger than a cache allocation marker and is the only projected range.
fn assert_id_read(
    fixture: &Fixture,
    policy: DataCachePolicy,
    awaited: bool,
    (requests, hits, misses): (u64, u64, u64),
) {
    use novarocks_connector_api::connector::ConnectorIoBytes;
    let mut request = fixture.request(
        FileFormat::Parquet(ParquetInterpretationPolicy::UseArrowHint),
        FileProjection::RootNames(vec!["id".into()]),
        1024,
        1024 * 1024,
    );
    let inspection = inspect_parquet_metadata(
        fixture.file.clone(),
        Some(policy.clone()),
        request.context.clone(),
        ParquetInterpretationPolicy::UseArrowHint,
    )
    .unwrap();
    assert!(inspection.storage_bytes_read() > 0);
    assert_eq!(
        inspection
            .raw_metadata()
            .row_group(0)
            .column(0)
            .byte_range(),
        (4, 4505)
    );
    let cached = ConnectorIoBytes::default();
    let external = ConnectorIoBytes::default();
    let physical =
        ConnectorIoBytes::default().child_with_read_sources(cached.clone(), external.clone());
    request.file = fixture
        .file
        .access()
        .clone()
        .with_physical_read_bytes(Some(&physical))
        .bind(0, fixture.file.identity().clone())
        .unwrap();
    request.cache = Some(policy);
    request.options.coalesce_reads = false;
    request.row_groups = Some(vec![0]);
    let (batches, metrics) = if awaited {
        fixture.io.handle().block_on(async {
            let mut reader = open_file_reader_async(request, Some(&inspection))
                .await
                .unwrap();
            let mut batches = Vec::new();
            while let Some(batch) = reader.next_batch().await.unwrap() {
                batches.push(batch);
            }
            (batches, reader.metrics_snapshot())
        })
    } else {
        let mut reader =
            open_file_reader_with_parquet_inspection(request, Some(&inspection)).unwrap();
        (collect(reader.as_mut()).unwrap(), reader.metrics_snapshot())
    };
    let mut ids = Vec::new();
    for batch in batches {
        assert_eq!(batch.batch.num_columns(), 1);
        let values = batch
            .batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(values.null_count(), 0);
        ids.extend_from_slice(values.values());
    }
    assert_eq!(ids, (0..1024i64).collect::<Vec<_>>());
    assert_eq!(ids.iter().sum::<i64>(), 523_776);
    assert_eq!(metrics.read_requests, requests);
    assert_eq!(metrics.bytes_read, requests * 4505);
    assert_eq!(physical.snapshot(), Some(4505));
    assert_eq!(cached.snapshot(), Some(hits * 4505));
    assert_eq!(external.snapshot(), Some(requests * 4505));
    assert_eq!((metrics.cache_hits, metrics.cache_misses), (hits, misses));
}

#[test]
fn parquet_exact_ranges_use_the_bound_file_cache() {
    let cache = file_cache(1024 * 1024);
    let resolver = FsAccessResolver::new().with_file_cache(cache.clone());
    let fixture = pyarrow_range_fixture(&resolver);
    assert_id_read(&fixture, range_policy(true, true), false, (1, 0, 1));
    let stored = cache.lookup(&fixture.file, 4, 4505).unwrap();
    let original = std::fs::read(fixture.file.identity().path()).unwrap();
    assert_eq!(stored.as_ref(), &original[4..4509]);
    assert_id_read(&fixture, range_policy(true, true), true, (0, 1, 0));
    assert_id_read(&fixture, range_policy(false, false), false, (1, 0, 0));
    let no_service = pyarrow_range_fixture(&FsAccessResolver::new());
    assert_id_read(&no_service, range_policy(true, true), true, (1, 0, 0));
}

#[test]
fn parquet_read_only_cache_hits_prewarmed_ranges_without_populating_misses() {
    let cache = file_cache(1024 * 1024);
    let resolver = FsAccessResolver::new().with_file_cache(cache.clone());
    let fixture = pyarrow_range_fixture(&resolver);
    for awaited in [false, true] {
        assert_id_read(&fixture, range_policy(true, false), awaited, (1, 0, 1));
        assert_eq!(cache.indexed_bytes(), 0);
    }
    assert_id_read(&fixture, range_policy(false, true), true, (1, 0, 0));
    assert_id_read(&fixture, range_policy(true, false), false, (0, 1, 0));
}

#[test]
fn parquet_fill_only_preserves_lru_order_across_versions_and_domains() {
    use novarocks_connector_types::StorageAccessDomainId;
    use novarocks_fs::FileIdentity;

    // Two 4,505-byte ranges plus their keys fit. A third forces eviction.
    let cache = file_cache(12 * 1024);
    let resolver = FsAccessResolver::new().with_file_cache(cache);
    let mut fixture = pyarrow_range_fixture(&resolver);
    let path = fixture.file.identity().path().to_owned();
    let bind = |domain, time| {
        resolver
            .resolve_location(StorageAccessDomainId::from_bytes([domain; 32]), &path, None)
            .unwrap()
            .bind(
                0,
                FileIdentity::new(&path, 73_651, time)
                    .with_generation(novarocks_fs::FileGeneration::immutable([1; 16], 41)),
            )
            .unwrap()
    };
    fixture.file = bind(1, None);
    assert_id_read(&fixture, range_policy(true, true), false, (1, 0, 1));
    fixture.file = bind(1, Some(0));
    assert_id_read(&fixture, range_policy(true, true), true, (1, 0, 1));
    fixture.file = bind(1, None);
    assert_id_read(&fixture, range_policy(false, true), false, (1, 0, 0));
    fixture.file = bind(2, Some(0));
    assert_id_read(&fixture, range_policy(true, true), false, (1, 0, 1));
    fixture.file = bind(1, None);
    assert_id_read(&fixture, range_policy(true, false), true, (1, 0, 1));
    fixture.file = bind(1, Some(0));
    assert_id_read(&fixture, range_policy(true, false), false, (0, 1, 0));
}

// The bound fixture supplies authorized input only. Unsupported format dispatch
// must refuse before interpreting its bytes, in both entry points.
#[test]
fn synchronous_orc_reads_are_refused_without_io() {
    let fixture = crate::common::orc::fixture("orders");
    let error = open_file_reader(crate::common::orc::request(&fixture))
        .err()
        .unwrap();
    assert_eq!(error.kind(), FileErrorKind::Unsupported);
    assert_eq!(fixture.io.block_on_bytes_calls(), 0);
}

fn orc_batches(
    name: &str,
    projection: FileProjection,
    range: FileReadRange,
) -> novarocks_fs::FileResult<Vec<novarocks_fs::FileBatch>> {
    let file = crate::common::orc::fixture(name);
    let mut request = file.request(FileFormat::Orc, projection, 3, 1024 * 1024);
    request.range = range;
    file.io.handle().block_on(async {
        let mut reader = open_file_reader_async(request, None).await?;
        let mut batches = Vec::new();
        while let Some(batch) = reader.next_batch().await? {
            batches.push(batch);
        }
        assert!(reader.next_batch().await?.is_none());
        Ok(batches)
    })
}

#[test]
fn orc_root_slots_and_positions_follow_physical_stripe_starts() {
    let read = |range| {
        let mut rows = Vec::new();
        for b in orc_batches("orders", FileProjection::RootIndices(vec![2, 1, 2]), range).unwrap() {
            assert!(std::sync::Arc::ptr_eq(b.batch.column(0), b.batch.column(2)));
            let positions = b.physical_row_positions.unwrap();
            assert_eq!(positions.null_count(), 0);
            for i in 0..b.batch.num_rows() {
                let value = |slot| {
                    b.batch
                        .column(slot)
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .unwrap()
                        .value(i)
                };
                rows.push((value(0), value(1), value(2), positions.value(i)));
            }
        }
        rows
    };
    let expected = [
        (11, 1100, 11, 0),
        (12, 1200, 12, 1),
        (13, 1300, 13, 2),
        (14, 1400, 14, 3),
    ];
    assert_eq!(read(FileReadRange::WholeFile), expected);
    for cut in [4, 265] {
        assert_eq!(read(FileReadRange::bounded(0, cut).unwrap()), expected[..2]);
        assert_eq!(
            read(FileReadRange::bounded(cut, 961 - cut).unwrap()),
            expected[2..]
        );
    }
    assert!(read(FileReadRange::bounded(4, 261).unwrap()).is_empty());
    assert!(read(FileReadRange::bounded(266, 695).unwrap()).is_empty());
    let empty = orc_batches(
        "orders",
        FileProjection::RootIndices(vec![]),
        FileReadRange::bounded(265, 696).unwrap(),
    )
    .unwrap();
    assert_eq!(empty[0].batch.num_columns(), 0);
    assert_eq!(empty[0].batch.num_rows(), 2);
    assert_eq!(
        empty[0].physical_row_positions.as_ref().unwrap().values(),
        &[2, 3]
    );
    let named = orc_batches(
        "orders_zlib",
        FileProjection::RootNames(vec!["order_id".into()]),
        FileReadRange::WholeFile,
    )
    .unwrap();
    assert_eq!(
        named.iter().map(|b| b.batch.num_rows()).collect::<Vec<_>>(),
        [3, 1]
    );
    let nested = orc_batches("orders", FileProjection::All, FileReadRange::WholeFile).unwrap();
    let buyer = nested
        .last()
        .unwrap()
        .batch
        .column(0)
        .as_any()
        .downcast_ref::<arrow::array::StructArray>()
        .unwrap();
    assert_eq!(
        buyer
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap()
            .value(buyer.len() - 1),
        "Dan"
    );
}

#[test]
fn orc_decoder_rejects_only_selected_unsupported_subtrees() {
    use FileProjection::{All, RootIndices};
    let read = |name: &str, projection| orc_batches(name, projection, FileReadRange::WholeFile);
    for projection in [
        RootIndices(vec![3]),
        FileProjection::RootNames(vec!["ORDER_ID".into()]),
    ] {
        assert_eq!(
            read("orders", projection).unwrap_err().kind(),
            FileErrorKind::Invalid
        );
    }
    assert_eq!(
        read("orders", FileProjection::FieldIds(vec![17]))
            .unwrap_err()
            .kind(),
        FileErrorKind::Unsupported
    );
    for name in [
        "unknown_leaf",
        "empty_struct",
        "empty_child_plain",
        "empty_child_short",
        "nested_decimal",
        "decimal_exact",
        "decimal_up",
        "decimal_down",
        "decimal_negative",
        "decimal_remainder",
        "decimal_precision",
        "decimal_overflow",
        "decimal_null",
        "present_stream",
        "present_encoding",
    ] {
        assert_eq!(
            read(name, All).unwrap_err().kind(),
            FileErrorKind::Unsupported,
            "{name}"
        );
        let good = read(name, RootIndices(vec![1])).unwrap();
        let value = good[0]
            .batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0);
        assert_eq!(
            value,
            if name.starts_with("present_") { 12 } else { 11 },
            "{name}"
        );
    }
    for name in ["zone_empty", "zone_bad"] {
        assert_eq!(
            read(name, RootIndices(vec![1])).unwrap_err().kind(),
            FileErrorKind::Unsupported
        );
        assert_eq!(
            read(name, RootIndices(vec![])).unwrap()[0].batch.num_rows(),
            1
        );
    }
    for name in ["zone_utc", "zone_local", "zero_data", "zero_stream"] {
        assert_eq!(read(name, All).unwrap()[0].batch.num_rows(), 1);
    }
    for name in ["present_valid", "present_default"] {
        let values = read(name, All).unwrap();
        assert_eq!(values.len(), 3);
        for b in values {
            assert_eq!(
                b.batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .values(),
                &[11, 11, 11]
            );
        }
    }
    for name in ["present_truncated", "present_short", "present_missing"] {
        assert_eq!(
            read(name, All).unwrap_err().kind(),
            FileErrorKind::Corrupt,
            "{name}"
        );
    }
}

#[test]
fn orc_binary_direct_and_string_dictionaries_are_distinct() {
    let read = |name: &str, indices| {
        orc_batches(
            name,
            FileProjection::RootIndices(indices),
            FileReadRange::WholeFile,
        )
    };
    for suffix in ["", "_v2"] {
        let binary = read(&format!("binary_direct{suffix}"), vec![0]).unwrap();
        assert_eq!(
            binary[0]
                .batch
                .column(0)
                .as_any()
                .downcast_ref::<arrow::array::BinaryArray>()
                .unwrap()
                .value(0),
            b"A"
        );
        let strings = read(&format!("string_dictionary{suffix}"), vec![0]).unwrap();
        assert_eq!(
            strings[0]
                .batch
                .column(0)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
                .value(0),
            "A"
        );
        for name in ["binary_dictionary", "nested_binary"] {
            let name = format!("{name}{suffix}");
            assert_eq!(
                read(&name, vec![0]).unwrap_err().kind(),
                FileErrorKind::Corrupt
            );
            assert_eq!(read(&name, vec![1]).unwrap()[0].batch.num_rows(), 1);
        }
    }
    let good = orc_batches(
        "binary_change",
        FileProjection::RootIndices(vec![0]),
        FileReadRange::bounded(0, 40056).unwrap(),
    )
    .unwrap();
    assert_eq!(good.len(), 1);
    assert_eq!(read("binary_change", vec![1]).unwrap().len(), 2);
    assert_eq!(read("binary_change", vec![]).unwrap().len(), 2);
}

#[test]
fn orc_footer_preserves_file_order_and_raw_attributes() {
    use crate::common::orc::inspect;
    for name in ["orders", "large_tail"] {
        let read = inspect(name).unwrap();
        let facts = read.facts();
        assert_eq!(facts.types[0].subtypes, [1, 4, 5]);
        assert_eq!(facts.types[0].field_names, ["buyer", "total", "order_id"]);
        assert_eq!(facts.types[4].kind, 4);
        assert!(
            facts.types[4]
                .attributes
                .contains(&(Some("iceberg.id".into()), Some("17".into())))
        );
        assert_eq!(read.row_count(), 4);
        assert_eq!(read.file_size(), read.identity().file_size());
        let stripes = facts
            .stripes
            .iter()
            .map(|s| {
                (
                    s.ordinal,
                    s.offset,
                    s.index_length,
                    s.data_length,
                    s.footer_length,
                    s.first_row,
                    s.row_count,
                )
            })
            .collect::<Vec<_>>();
        assert_eq!(
            stripes,
            [(0, 3, 108, 25, 129, 0, 2), (1, 265, 108, 25, 129, 2, 2)]
        );
        assert_eq!(read.metrics_snapshot().rows_decoded, 0);
    }
    let read = inspect("orders_zlib").unwrap();
    assert_eq!(read.facts().compression, Some(1));
    assert_eq!(read.facts().stripes[0].row_count, 4);
    let attributes = inspect("attributes").unwrap();
    let pairs = |id: usize| {
        attributes.facts().types[id]
            .attributes
            .iter()
            .map(|(k, v)| (k.as_deref(), v.as_deref()))
            .collect::<Vec<_>>()
    };
    assert_eq!(pairs(2), [(Some("iceberg.id"), Some("31"))]);
    assert_eq!(
        pairs(4),
        [
            (Some("iceberg.id"), Some("17")),
            (Some("iceberg.id"), Some("18")),
            (Some("vendor"), None),
            (None, Some("tag"))
        ]
    );
}

#[test]
fn orc_footer_distinguishes_missing_fields_and_unknown_numbers() {
    use crate::common::orc::inspect;
    assert_eq!(inspect("bool_omitted").unwrap().facts().compression, None);
    assert_eq!(inspect("bool_none").unwrap().facts().compression, Some(0));
    assert_eq!(inspect("bool_none").unwrap().facts().types[1].kind, 0);
    let read = inspect("unknown_leaf").unwrap();
    assert_eq!(read.facts().types[1].kind, 99);
    assert_eq!(read.facts().types[2].kind, 4);
    for name in [
        "unknown_root",
        "unknown_branch",
        "unknown_compression",
        "encrypted",
    ] {
        assert_eq!(
            inspect(name).err().unwrap().kind(),
            FileErrorKind::Unsupported,
            "{name}"
        );
    }
    let read = inspect("empty_struct").unwrap();
    assert_eq!(read.row_count(), 2);
    assert_eq!(read.facts().types[0].field_names, ["buyer", "order_id"]);
    assert_eq!(read.facts().types[1].kind, 12);
    assert!(read.facts().types[1].subtypes.is_empty());
    assert_eq!(
        inspect("missing_buyer").unwrap().facts().types[0].field_names,
        ["order_id"]
    );
    for scheme in ["direct", "direct_v2", "dictionary", "dictionary_v2"] {
        let read = inspect(&format!("binary_{scheme}")).unwrap();
        assert_eq!(read.facts().types[1].kind, 8);
    }
    for name in ["string_dictionary", "string_dictionary_v2"] {
        assert_eq!(inspect(name).unwrap().facts().types[1].kind, 7);
    }
    for variant in [
        "exact",
        "up",
        "down",
        "remainder",
        "negative",
        "null",
        "overflow",
        "precision",
    ] {
        let read = inspect(&format!("decimal_{variant}")).unwrap();
        let decimal = &read.facts().types[1];
        assert_eq!(
            (decimal.kind, decimal.precision, decimal.scale),
            (14, Some(9), Some(2))
        );
    }
}

#[test]
fn orc_footer_checks_the_whole_directory_before_returning_it() {
    use crate::common::orc::inspect;
    let empty = inspect("empty").unwrap();
    assert_eq!(empty.row_count(), 0);
    assert!(empty.facts().stripes.is_empty());
    let zero = inspect("zero_data").unwrap();
    assert_eq!(zero.facts().stripes[0].data_length, 0);
    assert_eq!(zero.row_count(), 1);
    for name in [
        "rows_zero",
        "rows_missing",
        "footer_zero",
        "footer_missing",
        "extent_outside",
        "extent_overflow",
        "rows_overflow",
        "rows_mismatch",
        "empty_nonzero",
        "zero_bytes",
    ] {
        assert_eq!(
            inspect(name).err().unwrap().kind(),
            FileErrorKind::Corrupt,
            "{name}"
        );
    }
}

#[test]
fn orc_footer_differentiates_optional_statistics_and_decoder_failures() {
    use crate::common::orc::inspect;
    inspect("no_stats").unwrap();
    for level in ["file", "stripe"] {
        for suffix in ["", "_zlib"] {
            for case in ["absent", "no_count", "zero", "true"] {
                inspect(&format!("bool_{level}_{case}{suffix}")).unwrap();
            }
        }
        assert_eq!(
            inspect(&format!("bool_{level}_empty"))
                .err()
                .unwrap()
                .kind(),
            FileErrorKind::Unsupported
        );
    }
    // Compressed messages reach the SDK before it exposes its codec.
    // A failed worker poll must not be mistaken for a successful open.
    for (name, expected) in [
        ("bool_file_empty_zlib", FileErrorKind::Unsupported),
        ("bool_stripe_empty_zlib", FileErrorKind::Unsupported),
        ("bad_zlib", FileErrorKind::Corrupt),
    ] {
        match std::panic::catch_unwind(|| inspect(name)) {
            Ok(Err(error)) => assert_eq!(error.kind(), expected),
            Err(_) => eprintln!("SDK aborted metadata decoding for {name}"),
            Ok(Ok(_)) => panic!("unexpected metadata for {name}"),
        }
        assert_eq!(inspect("orders_zlib").unwrap().row_count(), 4);
    }
}

#[test]
fn orc_continuation_can_omit_positions_and_read_all_rows() {
    use novarocks_fs::{open_orc_footer_read, read_orc_footer_async};
    let file = crate::common::orc::fixture("orders");
    let handle = file.io.handle();
    for positions in [true, false] {
        let footer = handle
            .block_on(read_orc_footer_async(crate::common::orc::request(&file)))
            .unwrap();
        let mut reader =
            open_orc_footer_read(footer, FileProjection::RootIndices(vec![2]), positions).unwrap();
        let mut result = Vec::new();
        while let Some(b) = handle.block_on(reader.next_batch()).unwrap() {
            assert_eq!(b.physical_row_positions.is_some(), positions);
            let values = b
                .batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            result.extend_from_slice(values.values());
        }
        assert_eq!(result, [11, 12, 13, 14]);
    }
    assert!(
        orc_batches("empty", FileProjection::All, FileReadRange::WholeFile)
            .unwrap()
            .is_empty()
    );
}
