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

use arrow::array::Int32Array;
use bytes::BytesMut;
use novarocks_connector_types::{Bound, ConnectorValue};
use novarocks_fs::{
    FileErrorKind, FileFormat, FileIdentity, FileProjection, FileReadRange, PreparedFileInput,
    inspect_parquet_metadata, inspect_parquet_metadata_from_prepared,
    open_file_reader_with_parquet_inspection, parquet_footer_range, plan_parquet_input_ranges,
};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

use crate::common::{Fixture, between, collect, segments};

fn prepared_footer(fixture: &Fixture) -> PreparedFileInput {
    let bytes = std::fs::read(fixture.file.location().path()).expect("fixture bytes");
    let size = bytes.len();
    let tail = PreparedFileInput::new(
        &fixture.file,
        (size - 8) as u64,
        BytesMut::from(&bytes[size - 8..]),
    )
    .expect("prepared tail");
    let range = parquet_footer_range(&fixture.file, &tail).expect("footer range");
    let FileReadRange::Bounded { offset, length } = range else {
        panic!("footer is bounded")
    };
    assert_eq!(offset + length, size as u64);
    assert!(offset < (size - 8) as u64);
    PreparedFileInput::new(
        &fixture.file,
        offset,
        BytesMut::from(&bytes[offset as usize..]),
    )
    .expect("complete footer")
}

#[test]
fn prepared_footer_stages_exact_suffix_and_parses_without_second_get() {
    let fixture = Fixture::parquet();
    let complete = prepared_footer(&fixture);
    let request = fixture.request(
        FileFormat::Parquet(novarocks_fs::ParquetInterpretationPolicy::UseArrowHint),
        FileProjection::All,
        4,
        1024 * 1024,
    );
    let before = fixture.io.block_on_bytes_calls();
    std::fs::remove_file(fixture.file.location().path()).expect("remove source");
    let inspection = inspect_parquet_metadata_from_prepared(
        fixture.file.clone(),
        complete,
        request.context,
        novarocks_fs::ParquetInterpretationPolicy::UseArrowHint,
    )
    .expect("parse prepared footer");
    assert_eq!(inspection.row_groups().len(), 2);
    assert_eq!(fixture.io.block_on_bytes_calls(), before);
}

#[test]
fn prepared_footer_rejects_incomplete_or_wrong_identity() {
    let fixture = Fixture::parquet();
    let bytes = std::fs::read(fixture.file.location().path()).expect("fixture bytes");
    let size = bytes.len();
    let tail = PreparedFileInput::new(
        &fixture.file,
        (size - 8) as u64,
        BytesMut::from(&bytes[size - 8..]),
    )
    .expect("prepared tail");
    let request = fixture.request(
        FileFormat::Parquet(novarocks_fs::ParquetInterpretationPolicy::UseArrowHint),
        FileProjection::All,
        4,
        1024 * 1024,
    );
    assert_eq!(
        inspect_parquet_metadata_from_prepared(
            fixture.file.clone(),
            tail.clone(),
            request.context,
            novarocks_fs::ParquetInterpretationPolicy::UseArrowHint
        )
        .expect_err("only trailer cannot parse complete metadata")
        .kind(),
        FileErrorKind::Invalid
    );
    let wrong = fixture
        .file
        .access()
        .bind(
            0,
            FileIdentity::new(fixture.file.identity().path(), size as u64, Some(8)),
        )
        .expect("alternate identity");
    assert_eq!(
        parquet_footer_range(&wrong, &tail)
            .expect_err("wrong identity")
            .kind(),
        FileErrorKind::Invalid
    );
}

#[test]
fn inspection_reuses_footer_across_row_group_runs_and_preserves_positions() {
    let fixture = Fixture::parquet();
    let request = fixture.request(
        FileFormat::Parquet(novarocks_fs::ParquetInterpretationPolicy::UseArrowHint),
        FileProjection::All,
        2,
        1024 * 1024,
    );
    let inspection = inspect_parquet_metadata(
        fixture.file.clone(),
        request.context.clone(),
        novarocks_fs::ParquetInterpretationPolicy::UseArrowHint,
    )
    .expect("inspect file once");

    for (group, expected) in [(0, vec![0, 1, 2, 3]), (1, vec![4, 5, 6, 7])] {
        let mut request = fixture.request(
            FileFormat::Parquet(novarocks_fs::ParquetInterpretationPolicy::UseArrowHint),
            FileProjection::All,
            2,
            1024 * 1024,
        );
        request.row_groups = Some(vec![group]);
        let mut reader = open_file_reader_with_parquet_inspection(request, Some(&inspection))
            .expect("open run with inspected footer");
        assert_eq!(
            reader.metrics_snapshot().read_requests,
            0,
            "opening a later run must not refetch its footer"
        );
        let positions = collect(reader.as_mut())
            .expect("decode run")
            .iter()
            .flat_map(|batch| {
                batch
                    .physical_row_positions
                    .as_ref()
                    .expect("physical positions")
                    .values()
                    .to_vec()
            })
            .collect::<Vec<_>>();
        assert_eq!(positions, expected);
    }
}

#[test]
fn small_file_probe_serves_footer_and_later_runs_from_one_file_read() {
    let fixture = Fixture::parquet();
    assert!(fixture.file.identity().file_size() <= 64 * 1024);
    let request = fixture.request(
        FileFormat::Parquet(novarocks_fs::ParquetInterpretationPolicy::UseArrowHint),
        FileProjection::All,
        4,
        1024 * 1024,
    );
    let before = fixture.io.block_on_bytes_calls();
    let inspection = inspect_parquet_metadata(
        fixture.file.clone(),
        request.context,
        novarocks_fs::ParquetInterpretationPolicy::UseArrowHint,
    )
    .expect("inspect small file");
    assert_eq!(fixture.io.block_on_bytes_calls() - before, 1);

    for group in [0, 1] {
        let mut request = fixture.request(
            FileFormat::Parquet(novarocks_fs::ParquetInterpretationPolicy::UseArrowHint),
            FileProjection::All,
            4,
            1024 * 1024,
        );
        request.row_groups = Some(vec![group]);
        let mut reader = open_file_reader_with_parquet_inspection(request, Some(&inspection))
            .expect("open run from one small-file probe");
        let batches = collect(reader.as_mut()).expect("decode run from retained bytes");
        assert_eq!(
            batches
                .iter()
                .map(|batch| batch.batch.num_rows())
                .sum::<usize>(),
            4
        );
    }
    assert_eq!(
        fixture.io.block_on_bytes_calls() - before,
        1,
        "later runs must share the original whole-file probe"
    );
}

#[test]
fn inspection_rejects_different_file_identity() {
    let fixture = Fixture::parquet();
    let request = fixture.request(
        FileFormat::Parquet(novarocks_fs::ParquetInterpretationPolicy::UseArrowHint),
        FileProjection::All,
        4,
        1024 * 1024,
    );
    let inspection = inspect_parquet_metadata(
        fixture.file.clone(),
        request.context.clone(),
        novarocks_fs::ParquetInterpretationPolicy::UseArrowHint,
    )
    .expect("inspect file");
    let mut request = fixture.request(
        FileFormat::Parquet(novarocks_fs::ParquetInterpretationPolicy::UseArrowHint),
        FileProjection::All,
        4,
        1024 * 1024,
    );
    let identity = fixture.file.identity();
    request.file = fixture
        .file
        .access()
        .bind(
            0,
            FileIdentity::new(identity.path(), identity.file_size(), Some(8)),
        )
        .expect("bind altered identity");
    assert_eq!(
        plan_parquet_input_ranges(&request, &inspection)
            .expect_err("mismatched planning identity must be rejected")
            .kind(),
        FileErrorKind::Invalid
    );
    let error = open_file_reader_with_parquet_inspection(request, Some(&inspection))
        .err()
        .expect("mismatched file identity must be rejected");
    assert_eq!(error.kind(), FileErrorKind::Invalid);
}

#[test]
fn inspection_upgrades_page_index_once_for_later_runs() {
    let fixture = Fixture::parquet();
    let request = fixture.request(
        FileFormat::Parquet(novarocks_fs::ParquetInterpretationPolicy::UseArrowHint),
        FileProjection::All,
        4,
        1024 * 1024,
    );
    // Supply the footer without warming the whole-file buffer. The first
    // request for page indexes must still reach storage.
    let inspection = inspect_parquet_metadata_from_prepared(
        fixture.file.clone(),
        prepared_footer(&fixture),
        request.context,
        novarocks_fs::ParquetInterpretationPolicy::UseArrowHint,
    )
    .expect("inspect footer without page indexes");

    for (run, expected_index_requests) in [(0, true), (1, false)] {
        let mut request = fixture.request(
            FileFormat::Parquet(novarocks_fs::ParquetInterpretationPolicy::UseArrowHint),
            FileProjection::All,
            4,
            1024 * 1024,
        );
        request.row_groups = Some(vec![run]);
        request.options.enable_parquet_reader_page_index = true;
        request.predicates = [between(
            0,
            Some(ConnectorValue::Integer(2)),
            Some(ConnectorValue::Integer(5)),
        )]
        .into();
        let mut reader = open_file_reader_with_parquet_inspection(request, Some(&inspection))
            .expect("open indexed run");
        assert_eq!(
            reader.metrics_snapshot().read_requests > 0,
            expected_index_requests,
            "page indexes must be fetched only for the first indexed run"
        );
        collect(reader.as_mut()).expect("decode indexed run");
    }
}

#[test]
fn metadata_only_plan_uses_projected_column_range_without_decoder() {
    let fixture = Fixture::parquet();
    let mut request = fixture.request(
        FileFormat::Parquet(novarocks_fs::ParquetInterpretationPolicy::UseArrowHint),
        FileProjection::RootIndices(vec![0]),
        4,
        1024 * 1024,
    );
    request.row_groups = Some(vec![0]);
    request.options.coalesce_reads = false;
    let inspection = inspect_parquet_metadata(
        fixture.file.clone(),
        request.context.clone(),
        novarocks_fs::ParquetInterpretationPolicy::UseArrowHint,
    )
    .expect("inspect footer");
    let file = std::fs::File::open(fixture.file.location().path()).expect("fixture file");
    let footer = ParquetRecordBatchReaderBuilder::try_new(file).expect("fixture metadata");
    let (start, length) = footer.metadata().row_group(0).column(0).byte_range();

    assert_eq!(
        plan_parquet_input_ranges(&request, &inspection).expect("plan projected range"),
        vec![FileReadRange::Bounded {
            offset: start,
            length,
        }]
    );
}

#[test]
fn push_decoder_preserves_values_and_absolute_positions_across_disjoint_groups() {
    let fixture = Fixture::parquet_three_groups();
    let mut request = fixture.request(
        FileFormat::Parquet(novarocks_fs::ParquetInterpretationPolicy::UseArrowHint),
        FileProjection::All,
        1,
        1024 * 1024,
    );
    request.row_groups = Some(vec![0, 2]);
    request.options.enable_parquet_reader_page_index = true;
    let value = |value| Bound::Inclusive(ConnectorValue::Integer(value));
    request.predicates = [segments(
        0,
        [2, 3, 10, 11].map(|id| (value(id), value(id))),
        false,
    )]
    .into();
    let inspection = inspect_parquet_metadata(
        fixture.file.clone(),
        request.context.clone(),
        novarocks_fs::ParquetInterpretationPolicy::UseArrowHint,
    )
    .expect("inspect three-group file");
    let mut reader = open_file_reader_with_parquet_inspection(request, Some(&inspection))
        .expect("open disjoint row groups");
    let batches = collect(reader.as_mut()).expect("decode selected pages");
    let positions = batches
        .iter()
        .flat_map(|batch| {
            batch
                .physical_row_positions
                .as_ref()
                .expect("physical positions")
                .values()
                .to_vec()
        })
        .collect::<Vec<_>>();
    let values = batches
        .iter()
        .flat_map(|batch| {
            batch
                .batch
                .column(0)
                .as_any()
                .downcast_ref::<Int32Array>()
                .expect("id column")
                .values()
                .to_vec()
        })
        .collect::<Vec<_>>();
    assert_eq!(positions, vec![2, 3, 10, 11]);
    assert_eq!(values, vec![2, 3, 10, 11]);
    assert!(batches.iter().all(|batch| batch.batch.num_rows() == 1));
}

#[test]
fn bounded_decoding_with_unusable_dictionary_offsets_keeps_zero_column_cardinality() {
    use arrow::{
        array::RecordBatch,
        datatypes::{DataType, Field, Schema},
    };
    use parquet::{
        arrow::ArrowWriter,
        file::{metadata::ParquetMetaDataWriter, properties::WriterProperties},
    };
    use std::sync::Arc;
    // Write real plain pages. Replace only the optional offsets, with a
    // dictionary sentinel on the first physical column and on the projected one.
    let schema = Arc::new(Schema::new(vec![
        Field::new("a", DataType::Int32, false),
        Field::new("b", DataType::Int32, false),
    ]));
    let mut data = Vec::new();
    let props = WriterProperties::builder()
        .set_dictionary_enabled(false)
        .build();
    let mut writer = ArrowWriter::try_new(&mut data, schema.clone(), Some(props)).unwrap();
    for (a, b) in [(1, 10), (2, 20)] {
        writer
            .write(
                &RecordBatch::try_new(
                    schema.clone(),
                    vec![
                        Arc::new(Int32Array::from(vec![a, a])),
                        Arc::new(Int32Array::from(vec![b, b])),
                    ],
                )
                .unwrap(),
            )
            .unwrap();
        writer.flush().unwrap();
    }
    let metadata = writer.close().unwrap();
    let boundary = metadata.row_group(1).column(0).data_page_offset() as u64;
    let mut metadata = metadata.into_builder();
    let groups = metadata
        .take_row_groups()
        .into_iter()
        .map(|group| {
            let mut builder = group.into_builder();
            let columns = builder
                .take_columns()
                .into_iter()
                .enumerate()
                .map(|(i, col)| {
                    col.into_builder()
                        .set_dictionary_page_offset(Some(i as i64 - 1))
                        .build()
                        .unwrap()
                })
                .collect();
            builder.set_column_metadata(columns).build().unwrap()
        })
        .collect();
    let replaced = metadata.set_row_groups(groups).build();
    let tail = data.len() - 8;
    data.truncate(tail - u32::from_le_bytes(data[tail..tail + 4].try_into().unwrap()) as usize);
    ParquetMetaDataWriter::new(&mut data, &replaced)
        .finish()
        .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("orders");
    std::fs::write(&path, &data).unwrap();
    let fixture = Fixture::from_path(dir, path);
    let policy = novarocks_fs::ParquetInterpretationPolicy::SkipArrowHint;
    for projection in [vec![1], vec![1, 0], vec![]] {
        for (offset, length, expected) in [
            (0, boundary, 10),
            (boundary, data.len() as u64 - boundary, 20),
        ] {
            let mut request = fixture.request(
                FileFormat::Parquet(policy),
                FileProjection::RootIndices(projection.clone()),
                8,
                1024,
            );
            request.range = FileReadRange::bounded(offset, length).unwrap();
            let inspection =
                inspect_parquet_metadata(fixture.file.clone(), request.context.clone(), policy)
                    .unwrap();
            let planned = plan_parquet_input_ranges(&request, &inspection).unwrap();
            assert_eq!(planned.is_empty(), projection.is_empty());
            let mut reader =
                open_file_reader_with_parquet_inspection(request, Some(&inspection)).unwrap();
            let batches = collect(reader.as_mut()).unwrap();
            assert_eq!(batches.iter().map(|b| b.batch.num_rows()).sum::<usize>(), 2);
            for batch in batches {
                assert_eq!(batch.batch.num_columns(), projection.len());
                if let Some(i) = projection.len().checked_sub(1) {
                    let column = batch
                        .batch
                        .column(i)
                        .as_any()
                        .downcast_ref::<Int32Array>()
                        .unwrap();
                    assert!(column.values().iter().all(|&v| v == expected));
                }
            }
        }
    }
}
