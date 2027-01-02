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

//! The FS owner protects policy isolation and raw physical fact custody here.
//! Expected values come from the writer's original schema and ordered footer
//! entries; no Connector schema or table default participates in interpretation.

use std::collections::HashMap;
use std::sync::Arc;

use arrow::array::{Int32Array, RecordBatch};
use arrow::datatypes::{DataType, Field, Schema};
use novarocks_fs::{
    FileErrorKind, FileFormat, FileProjection, ParquetInterpretationPolicy,
    inspect_parquet_metadata, open_file_reader_with_parquet_inspection, plan_parquet_input_ranges,
};
use parquet::arrow::{ARROW_SCHEMA_META_KEY, ArrowWriter, PARQUET_FIELD_ID_META_KEY};
use parquet::file::metadata::KeyValue;

use crate::common::Fixture;

fn policy_fixture(bad_last_hint: bool) -> Fixture {
    let directory = tempfile::tempdir().expect("tempdir");
    let path = directory.path().join("policy.parquet");
    let schema = Arc::new(Schema::new(vec![
        Field::new("value", DataType::Int32, false).with_metadata(HashMap::from([
            (PARQUET_FIELD_ID_META_KEY.to_string(), "77".to_string()),
            ("hint-only".to_string(), "writer-field-metadata".to_string()),
        ])),
    ]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(Int32Array::from(vec![1, 2, 3]))],
    )
    .expect("batch");
    let mut writer =
        ArrowWriter::try_new(std::fs::File::create(&path).expect("file"), schema, None)
            .expect("writer");
    writer.write(&batch).expect("write");
    writer.append_key_value_metadata(KeyValue::new("duplicate".to_string(), "first".to_string()));
    writer.append_key_value_metadata(KeyValue::new("duplicate".to_string(), "last".to_string()));
    if bad_last_hint {
        writer.append_key_value_metadata(KeyValue::new(
            ARROW_SCHEMA_META_KEY.to_string(),
            "not-base64".to_string(),
        ));
    }
    writer.close().expect("close");
    Fixture::from_path(directory, path)
}

#[test]
fn same_file_interpretations_preserve_physical_facts_and_apply_the_selected_hint_policy() {
    let fixture = policy_fixture(false);
    let request = fixture.request(
        FileFormat::Parquet(ParquetInterpretationPolicy::UseArrowHint),
        FileProjection::All,
        4,
        1024 * 1024,
    );
    let inspect = |policy| {
        inspect_parquet_metadata(fixture.file.clone(), request.context.clone(), policy)
            .expect("inspect under selected policy")
    };
    let skipped = inspect(ParquetInterpretationPolicy::SkipArrowHint);
    let used = inspect(ParquetInterpretationPolicy::UseArrowHint);
    assert!(
        !skipped
            .schema()
            .field(0)
            .metadata()
            .contains_key("hint-only")
    );
    assert_eq!(
        used.schema()
            .field(0)
            .metadata()
            .get("hint-only")
            .map(String::as_str),
        Some("writer-field-metadata")
    );
    for inspection in [&used, &skipped] {
        assert_eq!(inspection.physical_columns()[0].field_id(), Some(77));
        let raw = inspection.raw_metadata().file_metadata();
        assert_eq!(raw.schema().get_fields()[0].get_basic_info().id(), 77);
        let duplicates = raw
            .key_value_metadata()
            .expect("footer KV")
            .iter()
            .filter(|kv| kv.key == "duplicate")
            .map(|kv| kv.value.as_deref())
            .collect::<Vec<_>>();
        assert_eq!(duplicates, vec![Some("first"), Some("last")]);
    }
}

#[test]
fn bad_last_arrow_hint_is_not_a_fallback_and_skip_policy_ignores_all_hints() {
    let fixture = policy_fixture(true);
    let request = fixture.request(
        FileFormat::Parquet(ParquetInterpretationPolicy::UseArrowHint),
        FileProjection::All,
        4,
        1024 * 1024,
    );
    let error = inspect_parquet_metadata(
        fixture.file.clone(),
        request.context.clone(),
        ParquetInterpretationPolicy::UseArrowHint,
    )
    .expect_err("last hint is invalid; do not fall back to earlier valid hint");
    assert_eq!(error.kind(), FileErrorKind::Corrupt);
    let inspection = inspect_parquet_metadata(
        fixture.file.clone(),
        request.context.clone(),
        ParquetInterpretationPolicy::SkipArrowHint,
    )
    .expect("all hint bytes are irrelevant to skip policy");
    assert_eq!(inspection.physical_columns()[0].field_id(), Some(77));
    let mut request = request;
    request.format = FileFormat::Parquet(ParquetInterpretationPolicy::SkipArrowHint);
    request.options.enable_parquet_reader_page_index = true;
    request.predicates = [crate::common::between(
        0,
        Some(novarocks_connector_types::ConnectorValue::Integer(2)),
        None,
    )]
    .into();
    let mut reader = open_file_reader_with_parquet_inspection(request, Some(&inspection))
        .expect("same skip policy for decoder");
    let batches = crate::common::collect(reader.as_mut()).expect("read physical data");
    assert!(reader.metrics_snapshot().page_index_attempts > 0);
    assert_eq!(
        batches
            .iter()
            .map(|batch| batch.batch.num_rows())
            .sum::<usize>(),
        3
    );
}

#[test]
fn inspection_cannot_be_used_under_a_different_interpretation_policy() {
    let fixture = policy_fixture(false);
    let request = fixture.request(
        FileFormat::Parquet(ParquetInterpretationPolicy::UseArrowHint),
        FileProjection::All,
        4,
        1024 * 1024,
    );
    let inspection = inspect_parquet_metadata(
        fixture.file.clone(),
        request.context.clone(),
        ParquetInterpretationPolicy::SkipArrowHint,
    )
    .expect("skip inspection");
    assert_eq!(
        plan_parquet_input_ranges(&request, &inspection)
            .unwrap_err()
            .kind(),
        FileErrorKind::Invalid
    );
    let error = open_file_reader_with_parquet_inspection(request, Some(&inspection))
        .err()
        .expect("reader cannot inherit an incompatible schema");
    assert_eq!(error.kind(), FileErrorKind::Invalid);
}

#[test]
fn skip_policy_survives_async_and_prepared_footer_open() {
    let fixture = policy_fixture(true);
    let request = fixture.request(
        FileFormat::Parquet(ParquetInterpretationPolicy::SkipArrowHint),
        FileProjection::All,
        4,
        1024 * 1024,
    );
    let prepared = novarocks_fs::PreparedFileInput::new(
        &fixture.file,
        0,
        bytes::BytesMut::from(
            std::fs::read(fixture.file.location().path())
                .expect("file bytes")
                .as_slice(),
        ),
    )
    .expect("prepared file");
    let inspection = novarocks_fs::inspect_parquet_metadata_from_prepared(
        fixture.file.clone(),
        prepared,
        request.context.clone(),
        ParquetInterpretationPolicy::SkipArrowHint,
    )
    .expect("prepared footer ignores hint");
    assert_eq!(inspection.physical_columns()[0].field_id(), Some(77));
    fixture.io.handle().block_on(async {
        let inspection = novarocks_fs::inspect_parquet_metadata_async(
            fixture.file.clone(),
            request.context.clone(),
            ParquetInterpretationPolicy::SkipArrowHint,
        )
        .await
        .expect("async footer ignores hint");
        let mut reader = novarocks_fs::open_file_reader_async(request, Some(&inspection))
            .await
            .expect("async decoder retains policy");
        let mut rows = 0;
        while let Some(batch) = reader.next_batch().await.expect("async batch") {
            rows += batch.batch.num_rows();
        }
        assert_eq!(rows, 3);
        reader.close().expect("close async reader");
    });
}

#[test]
fn original_int96_stays_aligned_with_required_and_repeated_neighbors() {
    use novarocks_fs::{ParquetLeafOptions, ParquetLeafValues as Values};
    use parquet::data_type::{Int32Type, Int96, Int96Type};
    use parquet::file::writer::SerializedFileWriter;
    use parquet::schema::parser::parse_message_type;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("original.parquet");
    let schema = parse_message_type(
        "message data { required int32 id; optional int96 event; repeated int32 amounts; }",
    )
    .unwrap();
    let mut writer = SerializedFileWriter::new(
        std::fs::File::create(&path).unwrap(),
        Arc::new(schema),
        Default::default(),
    )
    .unwrap();
    let mut time = Int96::new();
    time.set_data(123_456_789, 0, 2_634_167);
    for first in [7, 9] {
        let mut group = writer.next_row_group().unwrap();
        let mut id = group.next_column().unwrap().unwrap();
        id.typed::<Int32Type>()
            .write_batch(&[first, first + 1], None, None)
            .unwrap();
        id.close().unwrap();
        let mut event = group.next_column().unwrap().unwrap();
        event
            .typed::<Int96Type>()
            .write_batch(&[time], Some(&[0, 1]), None)
            .unwrap();
        event.close().unwrap();
        let mut amounts = group.next_column().unwrap().unwrap();
        amounts
            .typed::<Int32Type>()
            .write_batch(&[25, 2], Some(&[1, 1, 0]), Some(&[0, 1, 0]))
            .unwrap();
        amounts.close().unwrap();
        group.close().unwrap();
    }
    writer.close().unwrap();
    let fixture = Fixture::from_path(dir, path);
    let request = fixture.request(
        FileFormat::Parquet(ParquetInterpretationPolicy::SkipArrowHint),
        FileProjection::All,
        1,
        1024 * 1024,
    );
    fixture.io.handle().block_on(async {
        let footer = ParquetLeafOptions {
            small_file_threshold: novarocks_fs::SMALL_FILE_PROBE_MAX_BYTES,
            footer_read_size: 8,
            max_footer_read_size: 1024 * 1024,
            max_page_read_size: 1024 * 1024,
            use_bloom_filter: true,
        }
        .read_footer(request)
        .await
        .unwrap();
        let mut reader = footer
            .open_leaves(vec![1, 2, 0], std::sync::Arc::new([]))
            .await
            .unwrap();
        for row in 0..4 {
            let batch = reader.next_batch().await.unwrap().unwrap();
            assert_eq!((batch.first_row, batch.rows), (row, 1));
            let [event, amounts, id] = &batch.columns[..] else {
                panic!("missing leaf")
            };
            let Values::Int96(raw) = &event.values else {
                panic!("timestamp was converted")
            };
            assert_eq!(event.definitions, [i16::from(row % 2 == 1)]);
            if row % 2 == 0 {
                assert!(raw.is_empty());
                assert_eq!(amounts.repetitions, [0, 1]);
                assert_eq!(amounts.definitions, [1, 1]);
            } else {
                assert_eq!(raw[0].data(), [123_456_789, 0, 2_634_167]);
                assert_eq!(amounts.definitions, [0]);
            }
            assert!(matches!(&id.values, Values::Int32(v) if v == &[7+row as i32]));
        }
        assert!(reader.next_batch().await.unwrap().is_none());
        let metrics = reader.metrics_snapshot();
        assert_eq!(metrics.rows_decoded, 4);
        assert_eq!(metrics.bytes_read, fixture.file.identity().file_size());
    });
}
