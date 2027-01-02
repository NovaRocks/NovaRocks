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
use std::sync::Arc;

use arrow::array::{RecordBatch, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use bytes::Bytes;
use parquet::arrow::{ArrowWriter, arrow_reader::ArrowReaderMetadata};
use parquet::basic::{Encoding, EncodingMask};
use parquet::file::metadata::ColumnChunkMetaData;
use parquet::schema::parser::parse_message_type;
use parquet::schema::types::SchemaDescriptor;

use super::{
    ParquetInterpretationPolicy, ReaderSizing, decoder_batch_rows, decoder_layout,
    whole_chunk_dictionary,
};

#[test]
fn unknown_width_uses_only_the_row_limit() {
    let sizing = ReaderSizing {
        max_read_rows: NonZeroUsize::new(512).unwrap(),
        max_read_bytes: 0,
    };
    assert_eq!(decoder_batch_rows(sizing, None), 512);
    assert_eq!(decoder_batch_rows(sizing, Some(0)), 512);
    assert_eq!(decoder_batch_rows(sizing, Some(8)), 1);
}

#[test]
fn a_byte_target_keeps_eight_bit_packed_boolean_rows_per_byte() {
    let sizing = ReaderSizing {
        max_read_rows: NonZeroUsize::new(512).unwrap(),
        max_read_bytes: 1,
    };
    assert_eq!(decoder_batch_rows(sizing, Some(1)), 8);
}

#[test]
#[expect(deprecated, reason = "exercise the Parquet v1 footer rule")]
fn legacy_dictionary_proof_requires_only_dictionary_and_level_encodings() {
    let schema = parse_message_type("message table { required BINARY words (UTF8); }").unwrap();
    let schema = SchemaDescriptor::new(Arc::new(schema));
    let legacy = ColumnChunkMetaData::builder(schema.column(0))
        .set_dictionary_page_offset(Some(4))
        .set_encodings(vec![
            Encoding::PLAIN_DICTIONARY,
            Encoding::RLE,
            Encoding::BIT_PACKED,
        ])
        .build()
        .unwrap();
    assert!(whole_chunk_dictionary(&legacy));

    let with_plain = legacy
        .clone()
        .into_builder()
        .set_encodings(vec![
            Encoding::PLAIN_DICTIONARY,
            Encoding::RLE,
            Encoding::PLAIN,
        ])
        .build()
        .unwrap();
    assert!(!whole_chunk_dictionary(&with_plain));

    let empty_data_page_mask = legacy
        .into_builder()
        .set_page_encoding_stats_mask(EncodingMask::default())
        .build()
        .unwrap();
    assert!(!whole_chunk_dictionary(&empty_data_page_mask));
}

#[test]
fn split_proves_each_column_once_and_sizes_each_active_group() {
    let policy = ParquetInterpretationPolicy::DerivedByteRepresentation {
        preserve_top_level_dictionary: true,
    };
    let sizing = ReaderSizing {
        max_read_rows: NonZeroUsize::new(256).unwrap(),
        max_read_bytes: 80,
    };
    let schema = Arc::new(Schema::new(vec![
        Field::new("first", DataType::Utf8, false),
        Field::new("second", DataType::Utf8, false),
    ]));
    for group_count in [1, 8, 32] {
        let mut writer = ArrowWriter::try_new(Vec::new(), schema.clone(), None).unwrap();
        for group in 0..group_count {
            let value = if group % 2 == 0 {
                "narrow".to_owned()
            } else {
                "wider value".repeat(96)
            };
            let batch = RecordBatch::try_new(
                schema.clone(),
                vec![
                    Arc::new(StringArray::from(vec![value.as_str(); 8])),
                    Arc::new(StringArray::from(vec!["constant"; 8])),
                ],
            )
            .unwrap();
            writer.write(&batch).unwrap();
            writer.flush().unwrap();
        }
        let bytes = Bytes::from(writer.into_inner().unwrap());
        let metadata = ArrowReaderMetadata::load(&bytes, policy.arrow_options()).unwrap();
        let groups = (0..group_count).collect::<Vec<_>>();
        let layout = decoder_layout(&metadata, &[0, 1], &groups, &[0, 1], policy).unwrap();
        let rows: Vec<_> = groups
            .iter()
            .map(|group| layout.batch_rows(metadata.metadata(), &[*group], sizing))
            .collect();
        assert_eq!(layout.proof_visits, 2 * group_count);
        assert!(rows.iter().step_by(2).all(|size| *size == rows[0]));
        if group_count > 1 {
            assert!(rows[0] > rows[1], "{rows:?}");
            assert!(rows.iter().skip(1).step_by(2).all(|size| *size == rows[1]));
        }
        eprintln!(
            "row_groups={group_count} proof_visits={} active_groups_per_open=1 batch_rows={rows:?}",
            layout.proof_visits,
        );
    }
}

#[test]
fn raw_batch_width_uses_only_the_requested_descendants() {
    use arrow::array::{Int32Array, Int64Array, StructArray};
    let fields = vec![
        (
            Arc::new(Field::new("id", DataType::Int32, false)),
            Arc::new(Int32Array::from(vec![1, 2])) as arrow::array::ArrayRef,
        ),
        (
            Arc::new(Field::new("other", DataType::Int64, false)),
            Arc::new(Int64Array::from(vec![3, 4])) as arrow::array::ArrayRef,
        ),
    ];
    let rows = RecordBatch::try_from_iter([(
        "customer",
        Arc::new(StructArray::from(fields)) as arrow::array::ArrayRef,
    )])
    .unwrap();
    let mut writer = ArrowWriter::try_new(Vec::new(), rows.schema(), None).unwrap();
    writer.write(&rows).unwrap();
    let meta = writer.close().unwrap();
    let size = ReaderSizing {
        max_read_rows: NonZeroUsize::new(99).unwrap(),
        max_read_bytes: 120,
    };
    assert_eq!(super::leaf_batch_rows(&meta, &[0], &[0], size), 30);
    assert_eq!(super::leaf_batch_rows(&meta, &[0], &[0, 1], size), 10);
    assert_eq!(super::leaf_batch_rows(&meta, &[0], &[], size), 99);
}
